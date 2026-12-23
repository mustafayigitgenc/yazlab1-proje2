"""Deney kosucusu: senaryo x kontrol x tohum kombinasyonlarini calistirir ve ozetler.

Her kosu ayri bir simulator surecidir ve sistemin tamamindan (Kafka, Spark, karar
servisi) gecer. Ayni senaryo ve tohumda sabit, esik tabanli (adaptif) ve MADQN kosulari ayni yol agini,
ayni rota dosyasini ve ayni baslangic kosullarini kullanir.

Ciktilar (CIKTI_KLASORU altinda):
    deney_sonuclari.csv : her kosu icin bir satir
    deney_ozeti.md      : senaryo bazinda tohum ortalamalari ve yuzde degisim
"""
import csv
import json
import os
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path


def ortam(ad, varsayilan):
    deger = os.environ.get(ad, "")
    return deger if deger != "" else varsayilan


SENARYOLAR = ortam("DENEY_SENARYOLAR", "S1,S2,S3").split(",")
KONTROLLER = ortam("DENEY_KONTROLLER", "sabit,adaptif,madqn").split(",")
KONTROL_ADI = {"sabit": "Sabit", "adaptif": "Esik", "madqn": "MADQN"}
TOHUMLAR = [int(t) for t in ortam("DENEY_TOHUMLAR", "1,2,3").split(",")]
PARALEL = int(ortam("DENEY_PARALEL", "3"))
HIZ = ortam("HIZ_CARPANI", "4")   # Spark penceresiyle tutarli olmasi icin ortak ayar
ON_EK = ortam("DENEY_ON_EK", "deney")
# Her deney calistirmasinin kendi kimligi vardir; kosu kimlikleri asla tekrar kullanilmaz.
DENEY_ID = ortam("DENEY_ID", str(int(time.time())))
CIKTI = Path(ortam("CIKTI_KLASORU", "/veri/cikti"))

# (alan, baslik, birim, dusuk olmasi iyi mi)
METRIKLER = [
    ("ort_bekleme_s", "Ortalama bekleme suresi", "s", True),
    ("ort_kuyruk_arac", "Ortalama kuyruk uzunlugu", "arac", True),
    ("ort_seyahat_s", "Ortalama seyahat suresi", "s", True),
    ("tamamlanan_arac", "Throughput (tamamlanan arac)", "arac", False),
    ("ort_hiz_ms", "Ortalama hiz", "m/s", False),
    ("ort_durus_sayisi", "Ortalama durus sayisi", "adet", True),
    ("ort_co2_g", "Arac basina CO2", "g", True),
]
SISTEM = [
    ("ort_gecikme_ms", "Uctan uca gecikme (ort.)", "ms"),
    ("p95_gecikme_ms", "Uctan uca gecikme (p95)", "ms"),
    ("kayit_saniye", "Islenen kayit / saniye", "kayit/s"),
    ("plan_degisimi", "Plan degisikligi", "adet"),
]


def kos(senaryo, kontrol, tohum):
    kosu_id = f"{ON_EK}-{senaryo}-{kontrol}-t{tohum}-{DENEY_ID}"
    ortam_d = dict(os.environ, TALEP_PLANI=senaryo, KONTROL_MODU=kontrol, TOHUM=str(tohum),
                   HIZ_CARPANI=HIZ, BASLAMA_BEKLEME_S="0", KOSU_ID=kosu_id)
    bas = time.time()
    print(f"[basladi] {kosu_id}", flush=True)
    with open(CIKTI / f"{kosu_id}.log", "w", encoding="utf-8") as log:
        kod = subprocess.run([sys.executable, "simulator.py"], env=ortam_d, stdout=log,
                             stderr=subprocess.STDOUT).returncode
    ozet_yolu = CIKTI / f"{kosu_id}.ozet.json"
    if kod != 0 or not ozet_yolu.exists():
        print(f"[HATA] {kosu_id} (cikis kodu {kod}); bkz. {kosu_id}.log", flush=True)
        return None
    ozet = json.loads(ozet_yolu.read_text(encoding="utf-8"))
    ozet["senaryo"] = senaryo
    print(f"[bitti]   {kosu_id} ({time.time() - bas:.0f} s) bekleme={ozet.get('ort_bekleme_s')} s "
          f"plan degisimi={ozet.get('plan_degisimi')}", flush=True)
    return ozet


def ortalama(satirlar, alan):
    degerler = [s[alan] for s in satirlar if s.get(alan) is not None]
    return sum(degerler) / len(degerler) if degerler else None


def bicim(deger):
    return "-" if deger is None else f"{deger:.2f}"


def ozet_yaz(sonuclar):
    alanlar = ["kosu_id", "senaryo", "kontrol", "tohum"] + [m[0] for m in METRIKLER] + \
              [m[0] for m in SISTEM] + ["toplam_arac", "ort_zaman_kaybi_s", "simulasyon_s", "duvar_saati_s"]
    with open(CIKTI / "deney_sonuclari.csv", "w", newline="", encoding="utf-8") as f:
        yazici = csv.DictWriter(f, fieldnames=alanlar, extrasaction="ignore")
        yazici.writeheader()
        yazici.writerows(sorted(sonuclar, key=lambda s: s["kosu_id"]))

    digerleri = [k for k in KONTROLLER if k != "sabit"]
    satir = ["# Deney ozeti", "",
             f"Her deger {len(TOHUMLAR)} tohumun ortalamasidir. Degisim = (yontem - sabit) / sabit.", ""]
    for senaryo in SENARYOLAR:
        grup = {k: [s for s in sonuclar if s["senaryo"] == senaryo and s["kontrol"] == k] for k in KONTROLLER}
        baslik = ["Metrik", "Birim", "Sabit"]
        for k in digerleri:
            baslik += [KONTROL_ADI.get(k, k), "Degisim"]
        satir += [f"## {senaryo}", "", "| " + " | ".join(baslik) + " |", "|" + "---|" * len(baslik)]
        for alan, ad, birim, _dusuk_iyi in METRIKLER:
            sabit = ortalama(grup.get("sabit", []), alan)
            hucre = [ad, birim, bicim(sabit)]
            for k in digerleri:
                deger = ortalama(grup.get(k, []), alan)
                degisim = f"{(deger - sabit) / sabit * 100:+.1f}%" if sabit and deger is not None else "-"
                hucre += [bicim(deger), degisim]
            satir.append("| " + " | ".join(hucre) + " |")
        satir += ["", "| Sistem metrigi | Birim | " + " | ".join(KONTROL_ADI.get(k, k) for k in KONTROLLER) + " |",
                  "|" + "---|" * (2 + len(KONTROLLER))]
        for alan, ad, birim in SISTEM:
            satir.append(f"| {ad} | {birim} | "
                         + " | ".join(bicim(ortalama(grup.get(k, []), alan)) for k in KONTROLLER) + " |")
        satir.append("")
    (CIKTI / "deney_ozeti.md").write_text("\n".join(satir) + "\n", encoding="utf-8")
    print("\n".join(satir))


def main():
    CIKTI.mkdir(parents=True, exist_ok=True)
    isler = [(s, k, t) for s in SENARYOLAR for t in TOHUMLAR for k in KONTROLLER]
    print(f"Deney {DENEY_ID}: {len(isler)} kosu, ayni anda {PARALEL}, hiz {HIZ}x", flush=True)
    bas = time.time()
    with ThreadPoolExecutor(max_workers=PARALEL) as havuz:
        sonuclar = [s for s in havuz.map(lambda i: kos(*i), isler) if s]
    print(f"Tum kosular bitti: {len(sonuclar)}/{len(isler)} basarili, {(time.time() - bas) / 60:.1f} dk", flush=True)
    # Ozet, bu deney kimligine ait tum kosulardan uretilir; boylece ayni DENEY_ID ile sonradan
    # eklenen kosular (or. yalnizca yeni bir kontrol yontemi) onceki kosularla birlestirilir.
    tumu = []
    for yol in sorted(CIKTI.glob(f"{ON_EK}-*-{DENEY_ID}.ozet.json")):
        ozet = json.loads(yol.read_text(encoding="utf-8"))
        ozet["senaryo"] = ozet["kosu_id"].split("-")[1]
        tumu.append(ozet)
    if tumu:
        global KONTROLLER
        KONTROLLER = [k for k in ("sabit", "adaptif", "madqn") if any(s["kontrol"] == k for s in tumu)]
        ozet_yaz(tumu)
    return 0 if len(sonuclar) == len(isler) else 1


if __name__ == "__main__":
    sys.exit(main())
