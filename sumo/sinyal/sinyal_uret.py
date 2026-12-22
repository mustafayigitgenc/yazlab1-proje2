"""K1, K2, K3 icin onceden tanimli sinyal planlarini uretir.

Ag dosyasindaki varsayilan programdan hangi baglantilarin ana yola (GMK Bulvari),
hangilerinin yan yola ait oldugu okunur; her plan icin yesil sureleri degistirilir.

Planlar (sari 3 s, tum kirmizi 2 s):
  sabit        : ana 45 s / yan 35 s, dongu  90 s  (sabit zamanli kontrolun plani)
  ana_oncelik  : ana 55 s / yan 25 s, dongu  90 s
  yan_oncelik  : ana 35 s / yan 45 s, dongu  90 s
  uzun_dongu   : ana 65 s / yan 45 s, dongu 120 s  (iki yon de yogunken)

Calistirma:
    python sinyal_uret.py
"""
from pathlib import Path

import sumolib

BURASI = Path(__file__).resolve().parent
AG = BURASI.parent / "ag" / "mersin.net.xml"
CIKTI = BURASI / "sinyal_planlari.add.xml"

KAVSAKLAR = ("K1", "K2", "K3")
ANA_YOL = "Gazi Mustafa Kemal"
PLANLAR = {"sabit": (45, 35), "ana_oncelik": (55, 25), "yan_oncelik": (35, 45), "uzun_dongu": (65, 45)}
SARI, TUM_KIRMIZI = 3, 2


def main():
    ag = sumolib.net.readNet(str(AG), withPrograms=True)
    satir = ['<?xml version="1.0" encoding="UTF-8"?>',
             "<!-- sinyal_uret.py tarafindan uretildi -->", "<additional>"]
    for k in KAVSAKLAR:
        tls = ag.getTLS(k)
        n = max(c[2] for c in tls.getConnections()) + 1
        ana = [False] * n
        for giris, _cikis, indeks in tls.getConnections():
            ana[indeks] = giris.getEdge().getName().startswith(ANA_YOL)
        fazlar = tls.getPrograms()["0"].getPhases()
        # Ana yolun yesil oldugu fazin durum dizgisi ve yan yolunki.
        def yesil_faz(ana_mi):
            for f in fazlar:
                if "y" in f.state:
                    continue
                yesiller = [i for i, c in enumerate(f.state) if c in "Gg"]
                if yesiller and all(ana[i] == ana_mi for i in yesiller):
                    return f.state
            raise SystemExit(f"{k}: yesil faz bulunamadi")
        s_ana, s_yan = yesil_faz(True), yesil_faz(False)
        sari = lambda s: "".join("y" if c in "Gg" else "r" for c in s)
        kirmizi = "r" * n
        for ad, (t_ana, t_yan) in PLANLAR.items():
            satir.append(f'    <tlLogic id="{k}" type="static" programID="{ad}" offset="0">')
            for durum, sure in ((s_ana, t_ana), (sari(s_ana), SARI), (kirmizi, TUM_KIRMIZI),
                                (s_yan, t_yan), (sari(s_yan), SARI), (kirmizi, TUM_KIRMIZI)):
                satir.append(f'        <phase duration="{sure}" state="{durum}"/>')
            satir.append("    </tlLogic>")
    satir.append("</additional>")
    CIKTI.write_text("\n".join(satir) + "\n", encoding="utf-8")
    print("Uretildi:", CIKTI)


if __name__ == "__main__":
    main()
