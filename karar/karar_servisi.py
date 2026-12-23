"""Karar servisi.

Spark'in urettigi kol gostergelerini (TOPIC_GOSTERGE) okur ve her pencere icin her
kavsak hakkinda iki ayri yontemle karar uretir:

    esik  : esik tabanli kural motoru (projenin onerdigi yontem)
    madqn : egitilmis MADQN ajanlari (literaturden karsilastirma yontemi)

Her karar TOPIC_KARAR'a "yontem" alaniyla yazilir; simulator kendi kontrol moduna
uyan karari uygular. Karari SUMO'ya uygulamak simulator servisinin isidir; boylece
analiz (Spark), karar ve kontrol katmanlari birbirinden ayridir.
"""
import json
import os
import time
from collections import defaultdict
from pathlib import Path

from confluent_kafka import Consumer, Producer

from kural_motoru import KuralMotoru
from madqn import MadqnDenetleyici, agirliklari_yukle


def ortam(ad, varsayilan):
    deger = os.environ.get(ad, "")
    return deger if deger != "" else varsayilan


KAFKA_BOOTSTRAP = ortam("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC_GOSTERGE = ortam("TOPIC_GOSTERGE", "trafik.gostergeler")
TOPIC_KARAR = ortam("TOPIC_KARAR", "trafik.kararlar")
KURALLAR_DOSYASI = Path(ortam("KURALLAR_DOSYASI", "/veri/yapilandirma/kurallar.json"))
MADQN_AGIRLIKLARI = Path(ortam("MADQN_AGIRLIKLARI", "/veri/yapilandirma/madqn_agirliklar.json"))
# Bir pencereye ait kayitlarin tamamlandigini anlamak icin beklenen sessizlik suresi.
SESSIZLIK_MS = int(ortam("PENCERE_SESSIZLIK_MS", "200"))


def simdi_ms():
    return int(time.time() * 1000)


def gunluk(*parca):
    print(time.strftime("%H:%M:%S"), *parca, flush=True)


def kafka_bekle(uretici):
    for deneme in range(60):
        try:
            uretici.list_topics(timeout=5)
            gunluk("Kafka'ya baglanildi:", KAFKA_BOOTSTRAP)
            return
        except Exception as hata:  # noqa: BLE001
            gunluk(f"Kafka bekleniyor ({deneme + 1}/60): {hata}")
            time.sleep(2)
    raise SystemExit("Kafka'ya baglanilamadi")


def main():
    kurallar = json.loads(KURALLAR_DOSYASI.read_text(encoding="utf-8"))
    madqn_aglari = None
    if MADQN_AGIRLIKLARI.exists():
        madqn_aglari, bilgi = agirliklari_yukle(MADQN_AGIRLIKLARI)
        gunluk("MADQN agirliklari yuklendi:", json.dumps(bilgi, ensure_ascii=False))
    else:
        gunluk("MADQN agirliklari bulunamadi; yalnizca esik tabanli karar uretilecek")
    motorlar = {}            # kosu_id -> KuralMotoru (ayni anda birden fazla kosu olabilir)
    madqnler = {}            # kosu_id -> MadqnDenetleyici
    son_sim = {}             # kosu_id -> gorulen son simulasyon saniyesi
    gunluk("Kurallar yuklendi:", json.dumps({a: kurallar[a] for a in (
        "esikler", "ardisik_pencere", "normale_donus_pencere", "yumusatma_pencere",
        "min_kontrol_araligi_s", "planlar")}, ensure_ascii=False))

    uretici = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP, "linger.ms": 0})
    kafka_bekle(uretici)
    tuketici = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": ortam("KARAR_GRUP_ID", "karar-servisi"),
        "auto.offset.reset": "latest",
        "enable.auto.commit": True,
    })
    tuketici.subscribe([TOPIC_GOSTERGE])

    # (kosu_id, pencere_bitis_ms) -> {kavsak: {yon: gosterge}}
    bekleyen = defaultdict(lambda: defaultdict(dict))
    son_mesaj_ms = simdi_ms()
    sayac = 0

    def pencereyi_isle(anahtar):
        nonlocal sayac
        kosu_id, bitis_ms = anahtar
        kavsaklar = bekleyen.pop(anahtar)
        karar_ms = simdi_ms()
        for kavsak in kurallar["kavsaklar"]:
            kollar = kavsaklar.get(kavsak, {})
            sim_s = max((g.get("sim_s", 0) for g in kollar.values()), default=None)
            if sim_s is None:
                sim_s = max((g.get("sim_s", 0) for kk in kavsaklar.values() for g in kk.values()), default=0)
            karar = motorlar[kosu_id].degerlendir(kavsak, kollar, sim_s)
            tum = [g for kk in kavsaklar.values() for g in kk.values()]
            ortak = {
                "kosu_id": kosu_id, "pencere_bitis_ms": bitis_ms, "sim_s": sim_s,
                "kaynak_uretim_ms": max((g.get("kaynak_uretim_ms", 0) for g in tum), default=0),
                "spark_ms": max((g.get("spark_ms", 0) for g in tum), default=0),
                "karar_ms": karar_ms,
            }
            kararlar = [{**karar, **ortak, "yontem": "esik"}]
            if kosu_id in madqnler:
                plan, degisti, q = madqnler[kosu_id].degerlendir(kavsak, kollar)
                kararlar.append({**karar, **ortak, "yontem": "madqn", "plan": plan, "degisti": degisti,
                                 "sebep": f"MADQN Q={q}" if q else "MADQN: karar araligi bekleniyor"})
            for k in kararlar:
                uretici.produce(TOPIC_KARAR, json.dumps(k, ensure_ascii=False).encode("utf-8"),
                                key=kavsak.encode("utf-8"))
                sayac += 1
            if karar["degisti"]:
                gunluk(f"[t={sim_s}s] {kavsak}: esik -> {karar['plan']} | {karar['sebep']}")
        uretici.flush(1)

    gunluk(f"Karar servisi basladi: {TOPIC_GOSTERGE} -> {TOPIC_KARAR}")
    son_rapor = time.time()
    try:
        while True:
            mesaj = tuketici.poll(SESSIZLIK_MS / 1000)
            if mesaj is not None and not mesaj.error():
                try:
                    g = json.loads(mesaj.value().decode("utf-8"))
                    anahtar = (g["kosu_id"], g["pencere_bitis_ms"])
                    kavsak, yon = g["kavsak"], g["yon"]
                except (ValueError, KeyError):
                    continue
                # Yeni kosu ya da ayni kimlikle bastan baslayan kosu: kural durumu sifirdan baslar.
                if g["kosu_id"] not in motorlar or g.get("sim_s", 0) < son_sim.get(g["kosu_id"], 0) - 60:
                    motorlar[g["kosu_id"]] = KuralMotoru(kurallar)
                    if madqn_aglari:
                        madqnler[g["kosu_id"]] = MadqnDenetleyici(madqn_aglari, kurallar["kavsaklar"],
                                                                  kurallar["planlar"]["varsayilan"])
                    gunluk("Yeni kosu:", g["kosu_id"])
                son_sim[g["kosu_id"]] = g.get("sim_s", 0)
                if kavsak in kurallar["kavsaklar"]:
                    bekleyen[anahtar][kavsak][yon] = g
                son_mesaj_ms = simdi_ms()
                # Daha yeni bir pencere geldiyse eskiler tamamlanmistir.
                for eski in sorted(a for a in bekleyen if a[0] == anahtar[0] and a[1] < anahtar[1]):
                    pencereyi_isle(eski)
            elif mesaj is None and bekleyen and simdi_ms() - son_mesaj_ms >= SESSIZLIK_MS:
                for anahtar in sorted(bekleyen, key=lambda a: a[1]):
                    pencereyi_isle(anahtar)
            if time.time() - son_rapor >= 30:
                son_rapor = time.time()
                gunluk(f"uretilen karar={sayac} izlenen kosu={len(motorlar)}")
    finally:
        tuketici.close()
        uretici.flush(5)


if __name__ == "__main__":
    main()
