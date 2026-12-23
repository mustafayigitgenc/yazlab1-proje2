"""Egitilmis MADQN ajanlarini veri hatti olmadan (cevrimdisi) hizlica degerlendirir.

Karar servisinin kullandigi denetleyici sinifi aynen kullanilir; asil karsilastirma
sistemin tamami uzerinden deney kosucusuyla yapilir.

    python egitim/madqn_degerlendir.py
"""
import json
import statistics
import sys
import tempfile
import xml.etree.ElementTree as ET
from pathlib import Path

KOK = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(KOK / "karar"))
from madqn import MadqnDenetleyici, agirliklari_yukle  # noqa: E402
from ortam import Ortam  # noqa: E402


def kos(ortam, senaryo, tohum, denetleyici):
    with tempfile.TemporaryDirectory() as tmp:
        yol = Path(tmp) / "tripinfo.xml"
        ortam.baslat(senaryo, tohum, tripinfo=yol)
        degisim = 0
        while ortam.t < 1800:
            gosterge, _kuyruk, bitti = ortam.pencere_ilerle()
            if denetleyici:
                for k in ortam.kavsaklar:
                    plan, degisti, _q = denetleyici.degerlendir(k, gosterge[k])
                    degisim += degisti
                    ortam.planla(k, plan)
            if bitti:
                break
        ortam.kapat()
        araclar = [a for a in ET.parse(yol).getroot().iter("tripinfo") if not a.get("id").startswith("engel")]
    return statistics.mean(float(a.get("waitingTime")) for a in araclar), degisim


def main():
    kurallar = json.loads((KOK / "yapilandirma" / "kurallar.json").read_text(encoding="utf-8"))
    aglar, bilgi = agirliklari_yukle(KOK / "yapilandirma" / "madqn_agirliklar.json")
    ortam = Ortam(kavsaklar=list(kurallar["kavsaklar"]))
    print("Agirliklar:", bilgi)
    for senaryo in ("S1", "S2", "S3"):
        for tohum in (1, 2, 3):
            sabit, _ = kos(ortam, senaryo, tohum, None)
            madqn, degisim = kos(ortam, senaryo, tohum, MadqnDenetleyici(aglar, kurallar["kavsaklar"]))
            print(f"{senaryo} tohum {tohum}: sabit {sabit:5.1f} s | madqn {madqn:5.1f} s "
                  f"({(madqn - sabit) / sabit * 100:+.1f}%), plan degisimi {degisim}", flush=True)


if __name__ == "__main__":
    main()
