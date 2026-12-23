"""SUMO simulasyonunu TraCI ile yurutur, arac verisini Kafka'ya yazar ve
karar servisinden gelen sinyal plani kararlarini SUMO'ya uygular.

Veri akisi:
    SUMO --TraCI--> bu servis --> Kafka (TOPIC_ARAC, TOPIC_DURUM)
    Kafka (TOPIC_KARAR) --> bu servis --TraCI--> SUMO  --> Kafka (TOPIC_UYGULAMA)
    Kosu bitince ozet metrikler --> Kafka (TOPIC_OZET) ve cikti klasoru

Tum ayarlar ortam degiskenlerinden okunur (bkz. .env.example).
"""
import json
import math
import os
import signal
import sys
import time
import uuid
import xml.etree.ElementTree as ET
from pathlib import Path

import sumolib
import traci
import traci.constants as tc


def ortam(ad, varsayilan):
    deger = os.environ.get(ad, "")
    return deger if deger != "" else varsayilan


# --- Yapilandirma -----------------------------------------------------------
KAFKA_BOOTSTRAP = ortam("KAFKA_BOOTSTRAP", "")          # bos ise Kafka'siz (kuru) calisir
TOPIC_ARAC = ortam("TOPIC_ARAC", "trafik.arac")
TOPIC_DURUM = ortam("TOPIC_DURUM", "trafik.durum")
TOPIC_KARAR = ortam("TOPIC_KARAR", "trafik.kararlar")
TOPIC_UYGULAMA = ortam("TOPIC_UYGULAMA", "trafik.uygulama")
TOPIC_OZET = ortam("TOPIC_OZET", "trafik.kosu_ozet")

SUMO_KLASORU = Path(ortam("SUMO_KLASORU", "/veri/sumo"))
AG_DOSYASI = ortam("SUMO_AG", "ag/mersin.net.xml")
SINYAL_DOSYASI = ortam("SUMO_SINYAL", "sinyal/sinyal_planlari.add.xml")
PLAN = ortam("TALEP_PLANI", "akis")                      # akis | S1 | S2 | S3
KONTROL = ortam("KONTROL_MODU", "adaptif")               # sabit | adaptif (esik) | madqn
# Karar servisi her pencerede iki yontemle karar yayinlar; bu kosu hangisini dinleyecek?
KARAR_YONTEMI = "madqn" if KONTROL == "madqn" else "esik"
TOHUM = int(ortam("TOHUM", "1"))
HIZ_CARPANI = float(ortam("HIZ_CARPANI", "1"))           # 1 = gercek zaman, 0 = olabildigince hizli
IZLEME_MESAFESI_M = float(ortam("IZLEME_MESAFESI_M", "250"))
KAVSAKLAR = [k.strip() for k in ortam("KAVSAKLAR", "K1,K2,K3").split(",") if k.strip()]
BASLANGIC_PLANI = ortam("BASLANGIC_SINYAL_PLANI", "sabit")
DURUM_ARALIGI_S = int(ortam("DURUM_ARALIGI_S", "5"))
BASLAMA_BEKLEME_S = float(ortam("BASLAMA_BEKLEME_S", "0"))
CIKTI_KLASORU = Path(ortam("CIKTI_KLASORU", "/veri/cikti"))
KOSU_ID = ortam("KOSU_ID", f"{PLAN}-{KONTROL}-t{TOHUM}-{int(time.time())}")
PENCERE_S = int(ortam("PENCERE_S", "10"))               # analiz penceresi (simulasyon saniyesi)
# Olay zamani: simulasyon zamani, hiz carpani ile duvar saatine olceklenir. Boylece
# olay zamani gercek zamanla birlikte ilerler ve ayni anda/art arda calisan kosularin
# kayitlari Spark tarafinda "gec veri" sayilmaz.
ADIM_MS = 1000.0 / HIZ_CARPANI if HIZ_CARPANI > 0 else 1000.0
PENCERE_MS = PENCERE_S * ADIM_MS

ARAC_UZUNLUGU_M = 7.0  # arac boyu + arac arasi bosluk (doluluk hesabi icin)


def simdi_ms():
    return int(time.time() * 1000)


def gunluk(*parca):
    print(time.strftime("%H:%M:%S"), *parca, flush=True)


# --- Kafka ------------------------------------------------------------------
class Yayinci:
    """Kafka uretici/tuketici sarmalayicisi. KAFKA_BOOTSTRAP bossa hicbir sey gondermez."""

    def __init__(self):
        self.uretici = None
        self.tuketici = None
        self.gonderilen = 0
        if not KAFKA_BOOTSTRAP:
            gunluk("KAFKA_BOOTSTRAP bos: Kafka'siz (kuru) calisiliyor")
            return
        from confluent_kafka import Consumer, Producer

        self.uretici = Producer({
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            "linger.ms": 20,
            "compression.type": "lz4",
            "queue.buffering.max.messages": 500000,
        })
        self.tuketici = Consumer({
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            # Her surec kendi tuketici grubunu kullanir: eski kararlar asla yeniden okunmaz.
            "group.id": f"simulator-{KOSU_ID}-{uuid.uuid4().hex[:8]}",
            "auto.offset.reset": "latest",
            "enable.auto.commit": True,
        })
        self._kafka_bekle()
        self.tuketici.subscribe([TOPIC_KARAR])

    def _kafka_bekle(self):
        for deneme in range(60):
            try:
                self.uretici.list_topics(timeout=5)
                gunluk("Kafka'ya baglanildi:", KAFKA_BOOTSTRAP)
                return
            except Exception as hata:  # noqa: BLE001
                gunluk(f"Kafka bekleniyor ({deneme + 1}/60): {hata}")
                time.sleep(2)
        raise SystemExit("Kafka'ya baglanilamadi")

    def gonder(self, topic, kayit, anahtar=""):
        self.gonderilen += 1
        if self.uretici is None:
            return
        veri = json.dumps(kayit, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        while True:
            try:
                self.uretici.produce(topic, veri, key=anahtar.encode("utf-8"))
                break
            except BufferError:
                self.uretici.poll(0.1)
        self.uretici.poll(0)

    def kararlari_al(self):
        if self.tuketici is None:
            return []
        kararlar = []
        while True:
            mesaj = self.tuketici.poll(0)
            if mesaj is None:
                break
            if mesaj.error():
                continue
            try:
                kararlar.append(json.loads(mesaj.value().decode("utf-8")))
            except ValueError:
                gunluk("Cozumlenemeyen karar mesaji atlandi")
        return kararlar

    def kapat(self):
        if self.uretici is not None:
            self.uretici.flush(10)
        if self.tuketici is not None:
            self.tuketici.close()


# --- Ag bilgisi -------------------------------------------------------------
def pusula_yonu(kenar):
    """Kavsaga giren kolun, kavsaga gore hangi yonde oldugu (K, G, D, B)."""
    sekil = kenar.getShape()
    (x1, y1), (x2, y2) = sekil[-2], sekil[-1]
    aci = math.degrees(math.atan2(y1 - y2, x1 - x2)) % 360
    if aci < 45 or aci >= 315:
        return "D"
    if aci < 135:
        return "K"
    if aci < 225:
        return "B"
    return "G"


def kollari_cikar(ag):
    """Her kavsak icin: sinyal baglanti indeksi -> yon; yon -> kol bilgisi."""
    indeks_yon, kollar = {}, {}
    for k in KAVSAKLAR:
        indeks_yon[k], kollar[k] = {}, {}
        for giris_serit, _cikis, indeks in ag.getTLS(k).getConnections():
            kenar = giris_serit.getEdge()
            yon = pusula_yonu(kenar)
            indeks_yon[k][indeks] = yon
            kollar[k][yon] = {
                "kenar": kenar.getID(),
                "yol": kenar.getName(),
                "serit": kenar.getLaneNumber(),
                "kapasite": round(kenar.getLaneNumber() * IZLEME_MESAFESI_M / ARAC_UZUNLUGU_M),
            }
    return indeks_yon, kollar


def senaryo_bulucu():
    yol = SUMO_KLASORU / "talep" / f"{PLAN}.zaman.json"
    dilimler = json.loads(yol.read_text(encoding="utf-8"))["dilimler"] if yol.exists() else []

    def bul(sim_s):
        for d in dilimler:
            if d["baslangic_s"] <= sim_s < d["bitis_s"]:
                return d["senaryo"]
        return dilimler[-1]["senaryo"] if dilimler else PLAN

    toplam = dilimler[-1]["bitis_s"] if dilimler else 3600
    return bul, toplam


# --- Kosu ozeti -------------------------------------------------------------
def tripinfo_ozeti(yol):
    """SUMO tripinfo ciktisindan arac basina ortalama trafik metriklerini hesaplar.

    Simulasyon bittiginde hala yolda olan araclar da ortalamalara dahildir;
    tamamlanan_arac (throughput) yalnizca varisina ulasanlari sayar.
    """
    if not yol.exists():
        return {}
    araclar = [a for a in ET.parse(yol).getroot().iter("tripinfo") if not a.get("id").startswith("engel")]
    if not araclar:
        return {"tamamlanan_arac": 0}
    tamamlanan = sum(1 for a in araclar if float(a.get("arrival")) >= 0)
    ort = lambda alan: round(sum(float(a.get(alan)) for a in araclar) / len(araclar), 3)
    co2 = [float(a.find("emissions").get("CO2_abs")) for a in araclar if a.find("emissions") is not None]
    toplam_yol = sum(float(a.get("routeLength")) for a in araclar)
    toplam_sure = sum(float(a.get("duration")) for a in araclar)
    return {
        "toplam_arac": len(araclar),
        "tamamlanan_arac": tamamlanan,
        "ort_bekleme_s": ort("waitingTime"),
        "ort_seyahat_s": ort("duration"),
        "ort_zaman_kaybi_s": ort("timeLoss"),
        "ort_durus_sayisi": ort("waitingCount"),
        "ort_hiz_ms": round(toplam_yol / toplam_sure, 3) if toplam_sure else 0,
        "ort_co2_g": round(sum(co2) / len(co2) / 1000, 2) if co2 else None,
    }


# --- Ana dongu --------------------------------------------------------------
def main():
    if BASLAMA_BEKLEME_S > 0:
        gunluk(f"Baslamadan once {BASLAMA_BEKLEME_S:.0f} s bekleniyor")
        time.sleep(BASLAMA_BEKLEME_S)

    ag_yolu = SUMO_KLASORU / AG_DOSYASI
    ag = sumolib.net.readNet(str(ag_yolu), withPrograms=True)
    indeks_yon, kollar = kollari_cikar(ag)
    senaryo_bul, toplam_sure = senaryo_bulucu()
    bitis_s = int(ortam("BITIS_S", str(toplam_sure)))

    CIKTI_KLASORU.mkdir(parents=True, exist_ok=True)
    tripinfo_yolu = CIKTI_KLASORU / f"{KOSU_ID}.tripinfo.xml"
    yayinci = Yayinci()

    gunluk(f"Kosu: {KOSU_ID} | plan={PLAN} kontrol={KONTROL} tohum={TOHUM} hiz={HIZ_CARPANI}x sure={bitis_s}s")
    for k in KAVSAKLAR:
        gunluk(f"  {k}: " + ", ".join(f"{y}={b['yol'] or b['kenar']}({b['serit']} serit)" for y, b in sorted(kollar[k].items())))

    traci.start([
        "sumo", "-n", str(ag_yolu),
        "-r", str(SUMO_KLASORU / "talep" / f"{PLAN}.rou.xml"),
        "-a", str(SUMO_KLASORU / SINYAL_DOSYASI),
        "--seed", str(TOHUM), "--step-length", "1",
        "--tripinfo-output", str(tripinfo_yolu),
        "--tripinfo-output.write-unfinished", "true",
        "--device.emissions.probability", "1",
        "--time-to-teleport", "-1",
        "--no-step-log", "--no-warnings", "--duration-log.disable",
    ])
    faz_sureleri = {
        k: {p.programID: [f.duration for f in p.phases] for p in traci.trafficlight.getAllProgramLogics(k)}
        for k in KAVSAKLAR
    }
    aktif_plan = {}
    for k in KAVSAKLAR:
        traci.trafficlight.setProgram(k, BASLANGIC_PLANI)
        aktif_plan[k] = BASLANGIC_PLANI

    izlenen = [tc.VAR_SPEED, tc.VAR_WAITING_TIME, tc.VAR_NEXT_TLS, tc.VAR_CO2EMISSION, tc.VAR_ROAD_ID]
    onceki_kol = {}          # arac -> (kavsak, yon)
    durdur = {"istek": False}
    signal.signal(signal.SIGTERM, lambda *_: durdur.update(istek=True))

    # Simulasyon saniyesi 0, bir pencere sinirina denk gelecek sekilde baslatilir.
    zaman_tabani_ms = int(math.ceil(time.time() * 1000 / PENCERE_MS) * PENCERE_MS)
    duvar_baslangic = zaman_tabani_ms / 1000 if HIZ_CARPANI > 0 else time.time()
    son_rapor = time.time()
    plan_degisimi = 0
    gecikmeler = []          # uctan uca gecikme ornekleri (ms)
    kuyruk_toplami = 0       # izlenen kollarda duran arac sayisinin adimlara gore toplami
    adim_sayisi = 0
    sim_s = 0
    try:
        while not durdur["istek"]:
            traci.simulationStep()
            sim_s = int(traci.simulation.getTime())
            zaman_ms = zaman_tabani_ms + round(sim_s * ADIM_MS)
            uretim_ms = simdi_ms()
            senaryo = senaryo_bul(sim_s - 1)

            for arac in traci.simulation.getDepartedIDList():
                if not arac.startswith("engel"):
                    traci.vehicle.subscribe(arac, izlenen)

            ortak = {"kosu_id": KOSU_ID, "sim_s": sim_s, "zaman_ms": zaman_ms, "uretim_ms": uretim_ms}
            gorulen = set()
            for arac, v in traci.vehicle.getAllSubscriptionResults().items():
                gorulen.add(arac)
                kavsak, yon = "", ""
                sonraki = v[tc.VAR_NEXT_TLS]
                if sonraki:
                    tls, indeks, mesafe, _durum = sonraki[0]
                    if tls in indeks_yon and mesafe <= IZLEME_MESAFESI_M:
                        kavsak, yon = tls, indeks_yon[tls].get(indeks, "")
                onceki = onceki_kol.get(arac)
                if onceki and onceki != (kavsak, yon):
                    # Arac onceki kolun dur cizgisini gecti.
                    yayinci.gonder(TOPIC_ARAC, {**ortak, "tur": "gecis", "arac_id": arac,
                                                "kavsak": onceki[0], "yon": onceki[1]}, onceki[0])
                if kavsak:
                    onceki_kol[arac] = (kavsak, yon)
                else:
                    onceki_kol.pop(arac, None)
                hiz = v[tc.VAR_SPEED]
                if kavsak and hiz < 0.1:
                    kuyruk_toplami += 1
                yayinci.gonder(TOPIC_ARAC, {
                    **ortak, "tur": "arac", "arac_id": arac, "kavsak": kavsak, "yon": yon,
                    "hiz": round(hiz, 2), "bekleme_s": round(v[tc.VAR_WAITING_TIME], 1),
                    "duruyor": 1 if hiz < 0.1 else 0,
                    "co2_mg": round(v[tc.VAR_CO2EMISSION], 1),
                    "kapasite": kollar[kavsak][yon]["kapasite"] if kavsak and yon in kollar[kavsak] else 0,
                }, kavsak)
            for arac in [a for a in onceki_kol if a not in gorulen]:
                kavsak, yon = onceki_kol.pop(arac)
                yayinci.gonder(TOPIC_ARAC, {**ortak, "tur": "gecis", "arac_id": arac,
                                            "kavsak": kavsak, "yon": yon}, kavsak)

            adim_sayisi += 1

            # Karar servisinden gelen kararlari uygula.
            for karar in yayinci.kararlari_al():
                if karar.get("kosu_id") != KOSU_ID or karar.get("kavsak") not in aktif_plan:
                    continue
                if karar.get("yontem", "esik") != KARAR_YONTEMI:
                    continue
                k, yeni = karar["kavsak"], karar.get("plan", "")
                onceki_plan = aktif_plan[k]
                uygulandi = False
                if KONTROL != "sabit" and yeni in faz_sureleri[k] and yeni != onceki_plan:
                    # Ayni fazdan devam edilir (sari/kirmizi atlanmaz); fazin kalan suresi
                    # yeni plandaki sureye gore ayarlanir.
                    faz = traci.trafficlight.getPhase(k)
                    gecen = traci.trafficlight.getSpentDuration(k)
                    traci.trafficlight.setProgram(k, yeni)
                    traci.trafficlight.setPhase(k, faz)
                    traci.trafficlight.setPhaseDuration(k, max(1.0, faz_sureleri[k][yeni][faz] - gecen))
                    aktif_plan[k] = yeni
                    uygulandi = True
                    plan_degisimi += 1
                    gunluk(f"[t={sim_s}s] {k}: {onceki_plan} -> {yeni} ({karar.get('sebep', '')})")
                uygulama_ms = simdi_ms()
                if karar.get("kaynak_uretim_ms"):
                    gecikmeler.append(uygulama_ms - karar["kaynak_uretim_ms"])
                yayinci.gonder(TOPIC_UYGULAMA, {
                    "kosu_id": KOSU_ID, "kontrol": KONTROL, "senaryo": senaryo,
                    "sim_s": sim_s, "zaman_ms": zaman_ms, "kavsak": k,
                    "onceki_plan": onceki_plan, "plan": aktif_plan[k], "onerilen_plan": yeni,
                    "uygulandi": 1 if uygulandi else 0,
                    "seviye": karar.get("seviye", ""), "sebep": karar.get("sebep", ""),
                    "ana_seviye": karar.get("ana_seviye", ""), "yan_seviye": karar.get("yan_seviye", ""),
                    "ana_doluluk": karar.get("ana_doluluk", 0), "yan_doluluk": karar.get("yan_doluluk", 0),
                    "pencere_bitis_ms": karar.get("pencere_bitis_ms", 0),
                    "kaynak_uretim_ms": karar.get("kaynak_uretim_ms", 0),
                    "spark_ms": karar.get("spark_ms", 0),
                    "karar_ms": karar.get("karar_ms", 0),
                    "uygulama_ms": uygulama_ms,
                    "gecikme_ms": uygulama_ms - karar.get("kaynak_uretim_ms", uygulama_ms),
                }, k)

            if sim_s % DURUM_ARALIGI_S == 0:
                for k in KAVSAKLAR:
                    yayinci.gonder(TOPIC_DURUM, {
                        "kosu_id": KOSU_ID, "kontrol": KONTROL, "senaryo": senaryo, "tohum": TOHUM,
                        "sim_s": sim_s, "zaman_ms": zaman_ms, "uretim_ms": uretim_ms,
                        "kavsak": k, "plan": aktif_plan[k], "faz": traci.trafficlight.getPhase(k),
                        "aktif_arac": len(gorulen),
                    }, k)

            if time.time() - son_rapor >= 10:
                son_rapor = time.time()
                gunluk(f"[t={sim_s}s] senaryo={senaryo} arac={len(gorulen)} kayit={yayinci.gonderilen} "
                       f"planlar={aktif_plan}")

            if sim_s >= bitis_s or traci.simulation.getMinExpectedNumber() <= 0:
                break
            if HIZ_CARPANI > 0:
                kalan = duvar_baslangic + sim_s / HIZ_CARPANI - time.time()
                if kalan > 0:
                    time.sleep(kalan)
    finally:
        traci.close()

    sure = time.time() - duvar_baslangic
    gecikmeler.sort()
    ozet = {
        "kosu_id": KOSU_ID, "plan": PLAN, "kontrol": KONTROL, "tohum": TOHUM,
        "hiz_carpani": HIZ_CARPANI, "bitis_ms": simdi_ms(),
        "simulasyon_s": sim_s, "duvar_saati_s": round(sure, 1),
        "gonderilen_kayit": yayinci.gonderilen,
        "kayit_saniye": round(yayinci.gonderilen / sure, 1) if sure else 0,
        "plan_degisimi": plan_degisimi,
        "ort_kuyruk_arac": round(kuyruk_toplami / adim_sayisi, 2) if adim_sayisi else 0,
        "karar_sayisi": len(gecikmeler),
        "ort_gecikme_ms": round(sum(gecikmeler) / len(gecikmeler)) if gecikmeler else 0,
        "p95_gecikme_ms": gecikmeler[int(len(gecikmeler) * 0.95)] if gecikmeler else 0,
        "en_yuksek_gecikme_ms": gecikmeler[-1] if gecikmeler else 0,
        **tripinfo_ozeti(tripinfo_yolu),
    }
    yayinci.gonder(TOPIC_OZET, ozet, KOSU_ID)
    yayinci.kapat()
    (CIKTI_KLASORU / f"{KOSU_ID}.ozet.json").write_text(
        json.dumps(ozet, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    gunluk("Kosu bitti:", json.dumps(ozet, ensure_ascii=False))


if __name__ == "__main__":
    sys.exit(main())
