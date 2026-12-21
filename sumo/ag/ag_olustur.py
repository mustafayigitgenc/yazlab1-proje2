"""OpenStreetMap verisinden SUMO yol agini uretir.

Adimlar:
  1. OSM -> ara (plain) dosyalar; her kavsagin dugumleri tek kavsakta birlestirilir.
  2. Birlesen kavsaklar K1, K2, K3 olarak adlandirilir, hizlar sehir ici sinira cekilir.
  3. Koridor disindaki yollar kirpilir ve mersin.net.xml uretilir.

Calistirma (SUMO kurulu ortamda ya da sumo konteynerinde):
    python ag_olustur.py
"""
import re
import subprocess
import tempfile
from pathlib import Path

BURASI = Path(__file__).resolve().parent
OSM = BURASI.parent / "osm" / "mersin_gmk.osm"
BIRLESTIRME = BURASI / "birlestirme.nod.xml"
CIKTI = BURASI / "mersin.net.xml"

YOL_TIPLERI = ",".join(
    f"highway.{t}" for t in (
        "trunk", "trunk_link", "primary", "primary_link",
        "secondary", "secondary_link", "tertiary", "tertiary_link",
    )
)
# Her kavsagi, birlestirilen dugumlerinden biriyle taniyoruz.
KAVSAK_DUGUMU = {"K1": "1282446403", "K2": "1263059482", "K3": "13347722289"}
HIZ_SINIRI = 13.89  # m/s = 50 km/sa (sehir ici)
# Koridor siniri (agin kendi x,y koordinatlarinda): xmin,ymin,xmax,ymax
SINIR = "1500,950,3200,1800"


def calistir(*arg):
    print(" ".join(str(a) for a in arg))
    subprocess.run([str(a) for a in arg], check=True)


def main():
    with tempfile.TemporaryDirectory() as tmp:
        on_ek = Path(tmp) / "ara"
        calistir(
            "netconvert", "--osm-files", OSM, "--node-files", BIRLESTIRME,
            "--keep-edges.by-type", YOL_TIPLERI, "--keep-edges.by-vclass", "passenger",
            "--geometry.remove", "--tls.discard-simple", "--remove-edges.isolated",
            "--output.street-names", "--plain-output-prefix", on_ek,
            "-o", Path(tmp) / "ara.net.xml",
        )
        dosyalar = {u: Path(f"{on_ek}.{u}.xml") for u in ("nod", "edg", "con", "typ")}
        metin = {u: p.read_text(encoding="utf-8") for u, p in dosyalar.items()}

        # Birlesmis kavsak kimliklerini bul ve K1/K2/K3 yap.
        for ad, dugum in KAVSAK_DUGUMU.items():
            m = re.search(r'<node id="(cluster_[^"]*)"', "\n".join(
                s for s in metin["nod"].splitlines() if dugum in s))
            if not m:
                raise SystemExit(f"{ad} icin birlesmis kavsak bulunamadi ({dugum})")
            eski = m.group(1)
            for u in metin:
                metin[u] = metin[u].replace(f'"{eski}"', f'"{ad}"')

        # Hiz sinirini uygula.
        def hiz(m):
            return f'speed="{min(float(m.group(1)), HIZ_SINIRI):.2f}"'
        metin["edg"] = re.sub(r'speed="([\d.]+)"', hiz, metin["edg"])
        metin["typ"] = re.sub(r'speed="([\d.]+)"', hiz, metin["typ"])

        for u, p in dosyalar.items():
            p.write_text(metin[u], encoding="utf-8")

        calistir(
            "netconvert",
            "--node-files", dosyalar["nod"], "--edge-files", dosyalar["edg"],
            "--connection-files", dosyalar["con"], "--type-files", dosyalar["typ"],
            "--keep-edges.in-boundary", SINIR, "--remove-edges.isolated",
            "--tls.default-type", "static", "--tls.cycle.time", "90",
            "--tls.yellow.time", "3", "--tls.allred.time", "2",
            "--no-turnarounds", "--output.street-names",
            "-o", CIKTI,
        )
    print("Uretildi:", CIKTI)


if __name__ == "__main__":
    main()
