"""MADQN (Multi-Agent DQN): her kavsak icin bagimsiz bir DQN ajani.

Bu modul hem egitimde hem karar servisinde kullanilir; boylece durum vektoru ve ag
iki tarafta birebir aynidir. Ag kucuk oldugu icin yalnizca NumPy ile yazilmistir.

Durum (12 boyut, kavsak basina):
    4 kol dolulugu            (ana yolun iki kolu, yan yolun iki kolu)
    4 kol duran arac orani    (kuyruk uzunlugu / koldaki arac sayisi)
    4 aktif plan (one-hot)
Eylem: onceden tanimli dort sinyal planindan biri.
"""
import json

import numpy as np

PLANLAR = ["sabit", "ana_oncelik", "yan_oncelik", "uzun_dongu"]
DURUM_BOYUTU = 12
KARAR_ARALIGI_PENCERE = 3      # ajan her 3 pencerede (30 simulasyon saniyesi) bir karar verir


def durum_vektoru(pencereler, yonler, plan):
    """Son pencerelerin kol gostergelerinden durum vektorunu kurar.

    pencereler: [{yon: {"doluluk", "kuyruk_uzunlugu", "arac_sayisi"}}, ...] (en yenisi sonda)
    yonler    : kollarin sirasi, or. ["B", "D", "K", "G"] (once ana yol, sonra yan yol)
    """
    v = np.zeros(DURUM_BOYUTU, dtype=np.float32)
    n = max(len(pencereler), 1)
    for i, yon in enumerate(yonler):
        doluluk = sum(p.get(yon, {}).get("doluluk", 0.0) for p in pencereler) / n
        arac = sum(p.get(yon, {}).get("arac_sayisi", 0.0) for p in pencereler)
        duran = sum(p.get(yon, {}).get("kuyruk_uzunlugu", 0.0) for p in pencereler)
        v[i] = min(doluluk, 1.5)
        v[4 + i] = duran / arac if arac > 0 else 0.0
    v[8 + PLANLAR.index(plan)] = 1.0
    return v


class Ag:
    """Iki gizli katmanli tam bagli ag (ReLU). Q(s, .) degerlerini verir."""

    def __init__(self, gizli=48, tohum=0, agirliklar=None):
        if agirliklar is not None:
            self.p = [np.asarray(a, dtype=np.float32) for a in agirliklar]
            return
        r = np.random.default_rng(tohum)
        boyut = [DURUM_BOYUTU, gizli, gizli, len(PLANLAR)]
        self.p = []
        for g, c in zip(boyut[:-1], boyut[1:]):
            self.p.append((r.standard_normal((g, c)) * np.sqrt(2.0 / g)).astype(np.float32))
            self.p.append(np.zeros(c, dtype=np.float32))

    def ileri(self, x, ara=False):
        w1, b1, w2, b2, w3, b3 = self.p
        h1 = np.maximum(x @ w1 + b1, 0)
        h2 = np.maximum(h1 @ w2 + b2, 0)
        q = h2 @ w3 + b3
        return (q, h1, h2) if ara else q

    def kopyala(self):
        return Ag(agirliklar=[a.copy() for a in self.p])


def agirliklari_kaydet(yol, aglar, bilgi):
    veri = {"bilgi": bilgi, "planlar": PLANLAR,
            "kavsaklar": {k: [a.round(5).tolist() for a in ag.p] for k, ag in aglar.items()}}
    with open(yol, "w", encoding="utf-8") as f:
        json.dump(veri, f)


def agirliklari_yukle(yol):
    with open(yol, encoding="utf-8") as f:
        veri = json.load(f)
    return {k: Ag(agirliklar=a) for k, a in veri["kavsaklar"].items()}, veri.get("bilgi", {})


class MadqnDenetleyici:
    """Bir kosu icin MADQN karar durumu: her kavsagin son pencereleri ve aktif plani."""

    def __init__(self, aglar, kavsak_tanimlari, baslangic_plani="sabit"):
        self.aglar = aglar
        self.yonler = {k: t["ana"] + t["yan"] for k, t in kavsak_tanimlari.items()}
        self.plan = {k: baslangic_plani for k in kavsak_tanimlari}
        self.gecmis = {k: [] for k in kavsak_tanimlari}
        self.sayac = {k: 0 for k in kavsak_tanimlari}

    def degerlendir(self, kavsak, kol_gostergeleri):
        """Her pencerede cagrilir. Donus: (plan, degisti, q_degerleri ya da None)."""
        g = self.gecmis[kavsak]
        g.append(kol_gostergeleri)
        del g[:-KARAR_ARALIGI_PENCERE]
        self.sayac[kavsak] += 1
        if self.sayac[kavsak] % KARAR_ARALIGI_PENCERE != 0 or kavsak not in self.aglar:
            return self.plan[kavsak], False, None
        q = self.aglar[kavsak].ileri(durum_vektoru(g, self.yonler[kavsak], self.plan[kavsak]))
        yeni = PLANLAR[int(np.argmax(q))]
        degisti = yeni != self.plan[kavsak]
        self.plan[kavsak] = yeni
        return yeni, degisti, [round(float(x), 3) for x in q]
