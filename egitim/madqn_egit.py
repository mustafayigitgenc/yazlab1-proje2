"""MADQN ajanlarini SUMO uzerinde egitir ve agirliklari yapilandirma klasorune yazar.

Her kavsagin kendi agi, kendi tekrar bellegi ve kendi odulu vardir (bagimsiz ogrenme).
Odul: kavsagin kollarindaki ortalama kuyrugun negatifi ve kucuk bir plan degistirme cezasi.

Calistirma (SUMO, traci, sumolib ve numpy kurulu ortamda):
    python egitim/madqn_egit.py --bolum 90
Egitim kaldigi yerden surdurulebilir (--devam).
"""
import argparse
import json
import pickle
import random
import sys
import time
from pathlib import Path

import numpy as np

KOK = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(KOK / "karar"))
from madqn import (DURUM_BOYUTU, KARAR_ARALIGI_PENCERE, PLANLAR, Ag, agirliklari_kaydet,  # noqa: E402
                   durum_vektoru)
from ortam import Ortam  # noqa: E402

GAMA = 0.9
OGRENME_ORANI = 1e-3
YIGIN = 64
HEDEF_GUNCELLEME = 150
BELLEK = 20000
KUYRUK_OLCEGI = 10.0
DEGISIM_CEZASI = 0.15
SENARYOLAR = ["S1", "S2", "S3"]
BOLUM_SURESI_S = 1800


class Ajan:
    def __init__(self, tohum):
        self.ag = Ag(tohum=tohum)
        self.hedef = self.ag.kopyala()
        self.bellek = []
        self.m = [np.zeros_like(p) for p in self.ag.p]
        self.v = [np.zeros_like(p) for p in self.ag.p]
        self.adim = 0
        self.r = random.Random(tohum)

    def sec(self, durum, epsilon):
        if self.r.random() < epsilon:
            return self.r.randrange(len(PLANLAR))
        return int(np.argmax(self.ag.ileri(durum)))

    def hatirla(self, *gecis):
        self.bellek.append(gecis)
        if len(self.bellek) > BELLEK:
            del self.bellek[0]

    def ogren(self):
        if len(self.bellek) < 4 * YIGIN:
            return 0.0
        s, a, r, s2, bitti = map(np.array, zip(*self.r.sample(self.bellek, YIGIN)))
        s, s2 = s.astype(np.float32), s2.astype(np.float32)
        hedef = r + GAMA * self.hedef.ileri(s2).max(axis=1) * (1 - bitti)
        q, h1, h2 = self.ag.ileri(s, ara=True)
        fark = q[np.arange(YIGIN), a] - hedef
        g = np.zeros_like(q)
        g[np.arange(YIGIN), a] = np.clip(fark, -1, 1) / YIGIN      # Huber kaybinin turevi
        w1, b1, w2, b2, w3, b3 = self.ag.p
        gw3, gb3 = h2.T @ g, g.sum(0)
        d2 = (g @ w3.T) * (h2 > 0)
        gw2, gb2 = h1.T @ d2, d2.sum(0)
        d1 = (d2 @ w2.T) * (h1 > 0)
        gw1, gb1 = s.T @ d1, d1.sum(0)
        self.adim += 1
        for i, grad in enumerate((gw1, gb1, gw2, gb2, gw3, gb3)):       # Adam
            self.m[i] = 0.9 * self.m[i] + 0.1 * grad
            self.v[i] = 0.999 * self.v[i] + 0.001 * grad * grad
            mh = self.m[i] / (1 - 0.9 ** self.adim)
            vh = self.v[i] / (1 - 0.999 ** self.adim)
            self.ag.p[i] = (self.ag.p[i] - OGRENME_ORANI * mh / (np.sqrt(vh) + 1e-8)).astype(np.float32)
        if self.adim % HEDEF_GUNCELLEME == 0:
            self.hedef = self.ag.kopyala()
        return float(np.abs(fark).mean())


def bolum_kos(ortam, ajanlar, yonler, senaryo, tohum, epsilon, ogren=True):
    """Bir bolum (1800 s) kosar. Donus: kavsak basina toplam odul ve ortalama kuyruk."""
    ortam.baslat(senaryo, tohum)
    gecmis = {k: [] for k in ajanlar}
    onceki = {}                     # kavsak -> (durum, eylem)
    odul_birikimi = {k: 0.0 for k in ajanlar}
    toplam_odul = {k: 0.0 for k in ajanlar}
    toplam_kuyruk, pencere_sayisi = 0.0, 0
    bitti = False
    while not bitti and ortam.t < BOLUM_SURESI_S:
        gosterge, kuyruk, bitti = ortam.pencere_ilerle()
        pencere_sayisi += 1
        toplam_kuyruk += sum(kuyruk.values())
        son = bitti or ortam.t >= BOLUM_SURESI_S
        for k, ajan in ajanlar.items():
            gecmis[k].append(gosterge[k])
            del gecmis[k][:-KARAR_ARALIGI_PENCERE]
            odul_birikimi[k] -= kuyruk[k] / KUYRUK_OLCEGI / KARAR_ARALIGI_PENCERE
            if pencere_sayisi % KARAR_ARALIGI_PENCERE != 0 and not son:
                continue
            durum = durum_vektoru(gecmis[k], yonler[k], ortam.plan[k])
            if k in onceki:
                s0, a0 = onceki[k]
                ajan.hatirla(s0, a0, odul_birikimi[k], durum, float(son))
                toplam_odul[k] += odul_birikimi[k]
                if ogren:
                    for _ in range(2):
                        ajan.ogren()
            eylem = ajan.sec(durum, epsilon)
            odul_birikimi[k] = -DEGISIM_CEZASI if PLANLAR[eylem] != ortam.plan[k] else 0.0
            ortam.planla(k, PLANLAR[eylem])
            onceki[k] = (durum, eylem)
    ortam.kapat()
    return toplam_odul, toplam_kuyruk / max(pencere_sayisi, 1)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bolum", type=int, default=90, help="toplam egitim bolumu sayisi")
    ap.add_argument("--sure", type=float, default=1e9, help="bu calistirmada en fazla saniye")
    ap.add_argument("--devam", action="store_true", help="kayitli durumdan surdur")
    ap.add_argument("--tohum", type=int, default=7)
    ap.add_argument("--durum", default=str(KOK / "egitim" / "egitim_durumu.pkl"))
    ap.add_argument("--cikti", default=str(KOK / "yapilandirma" / "madqn_agirliklar.json"))
    ap.add_argument("--gunluk", default=str(KOK / "egitim" / "egitim_gunlugu.csv"))
    a = ap.parse_args()

    kurallar = json.loads((KOK / "yapilandirma" / "kurallar.json").read_text(encoding="utf-8"))
    yonler = {k: t["ana"] + t["yan"] for k, t in kurallar["kavsaklar"].items()}
    ortam = Ortam(kavsaklar=list(yonler))
    r = random.Random(a.tohum)

    if a.devam and Path(a.durum).exists():
        with open(a.durum, "rb") as f:
            ajanlar, bolum, r = pickle.load(f)
    else:
        ajanlar = {k: Ajan(a.tohum + i) for i, k in enumerate(yonler)}
        bolum = 0
        Path(a.gunluk).write_text("bolum,senaryo,tohum,epsilon,ort_kuyruk,odul_K1,odul_K2,odul_K3\n")

    bas = time.time()
    while bolum < a.bolum and time.time() - bas < a.sure:
        epsilon = max(0.05, 1.0 - bolum / (0.6 * a.bolum))
        senaryo = SENARYOLAR[bolum % len(SENARYOLAR)]
        tohum = r.randrange(100, 100000)          # degerlendirme tohumlari (1, 2, 3) egitimde kullanilmaz
        odul, kuyruk = bolum_kos(ortam, ajanlar, yonler, senaryo, tohum, epsilon)
        bolum += 1
        with open(a.gunluk, "a") as f:
            f.write(f"{bolum},{senaryo},{tohum},{epsilon:.3f},{kuyruk:.2f},"
                    + ",".join(f"{odul[k]:.1f}" for k in yonler) + "\n")
        print(f"bolum {bolum}/{a.bolum} {senaryo} eps={epsilon:.2f} ort_kuyruk={kuyruk:.1f} "
              f"odul={ {k: round(v) for k, v in odul.items()} } ({time.time() - bas:.0f} s)", flush=True)
        with open(a.durum, "wb") as f:
            pickle.dump((ajanlar, bolum, r), f)
        agirliklari_kaydet(a.cikti, {k: aj.ag for k, aj in ajanlar.items()},
                           {"bolum": bolum, "gama": GAMA, "karar_araligi_s": 30,
                            "odul": "-(ortalama kuyruk)/10 - 0.15*[plan degisti]"})
    print("Egitim durumu:", bolum, "bolum")


if __name__ == "__main__":
    main()
