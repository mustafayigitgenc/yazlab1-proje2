"""senaryolar.json dosyasindan SUMO rota (talep) dosyalarini uretir.

Her plan icin iki dosya yazilir:
  <plan>.rou.xml      : arac akimlari (ve varsa serit kapatan engel araclari)
  <plan>.zaman.json   : hangi senaryonun hangi saniyeler arasinda aktif oldugu

Calistirma:
    python talep_uret.py
"""
import json
from pathlib import Path

BURASI = Path(__file__).resolve().parent


def plan_yaz(ad, adimlar, yapi):
    satir = [
        '<?xml version="1.0" encoding="UTF-8"?>',
        f"<!-- talep_uret.py tarafindan uretildi. Plan: {ad} -->",
        "<routes>",
        '    <vType id="otomobil" vClass="passenger" length="4.5" minGap="2.5" maxSpeed="13.89"'
        ' accel="2.6" decel="4.5" sigma="0.5"/>',
        '    <vType id="engel" vClass="passenger" length="6.0" minGap="1.0" color="1,0,0" guiShape="truck"/>',
    ]
    zaman, t = [], 0
    akimlar, engeller = [], []
    for i, adim in enumerate(adimlar):
        s = yapi["senaryolar"][adim["senaryo"]]
        bas, bit = t, t + adim["sure_s"]
        zaman.append({"senaryo": adim["senaryo"], "ad": s["ad"], "baslangic_s": bas, "bitis_s": bit})
        for akim, saatlik in s["talep"].items():
            if saatlik <= 0:
                continue
            a = yapi["akimlar"][akim]
            akimlar.append((bas, 
                f'    <flow id="{akim}.{i}" type="otomobil" begin="{bas}" end="{bit}"'
                f' from="{a["nereden"]}" to="{a["nereye"]}" period="exp({saatlik / 3600:.5f})"'
                f' departLane="best" departSpeed="max"/>'
            ))
        for j, e in enumerate(s["engeller"]):
            kenar = e["serit"].rsplit("_", 1)[0]
            serit_no = e["serit"].rsplit("_", 1)[1]
            engeller.append((bas, 
                f'    <vehicle id="engel.{i}.{j}" type="engel" depart="{bas}" departLane="{serit_no}"'
                f' departPos="{e["bitis_konumu_m"] - 1}" departSpeed="0">\n'
                f'        <route edges="{kenar}"/>\n'
                f'        <stop lane="{e["serit"]}" endPos="{e["bitis_konumu_m"]}" duration="{adim["sure_s"]}"/>\n'
                f"    </vehicle>"
            ))
        t = bit
    # SUMO, rota dosyasindaki ogelerin kalkis zamanina gore sirali olmasini ister.
    satir += [metin for _, metin in sorted(akimlar + engeller, key=lambda x: x[0])]
    satir.append("</routes>")
    (BURASI / f"{ad}.rou.xml").write_text("\n".join(satir) + "\n", encoding="utf-8")
    (BURASI / f"{ad}.zaman.json").write_text(
        json.dumps({"plan": ad, "toplam_sure_s": t, "dilimler": zaman}, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    print(f"{ad}: {t} s, {len(akimlar)} akim, {len(engeller)} engel")


def main():
    yapi = json.loads((BURASI / "senaryolar.json").read_text(encoding="utf-8"))
    for ad, adimlar in yapi["planlar"].items():
        plan_yaz(ad, adimlar, yapi)


if __name__ == "__main__":
    main()
