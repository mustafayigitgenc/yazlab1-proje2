"""MADQN egitimi icin SUMO ortami.

Gercek sistemdeki veri hattini taklit eder: kol gostergeleri 10 saniyelik pencerelerde,
Spark isiyle ayni tanimlarla hesaplanir ve kararlar sistemde olculen gecikmeyle
(yaklasik 11 simulasyon saniyesi) uygulanir. Boylece egitilen ajan, karar servisinde
gorecegi durumlarla egitilir.
"""
import math
from collections import defaultdict
from pathlib import Path

import sumolib
import traci
import traci.constants as tc

KOK = Path(__file__).resolve().parent.parent
PENCERE_S = 10
IZLEME_M = 250.0
ARAC_UZUNLUGU_M = 7.0
KARAR_GECIKMESI_S = 11


def pusula_yonu(kenar):
    sekil = kenar.getShape()
    (x1, y1), (x2, y2) = sekil[-2], sekil[-1]
    aci = math.degrees(math.atan2(y1 - y2, x1 - x2)) % 360
    return "D" if aci < 45 or aci >= 315 else "K" if aci < 135 else "B" if aci < 225 else "G"


class Ortam:
    def __init__(self, kavsaklar=("K1", "K2", "K3"), sumo_klasoru=KOK / "sumo"):
        self.kavsaklar = list(kavsaklar)
        self.sumo = Path(sumo_klasoru)
        ag = sumolib.net.readNet(str(self.sumo / "ag" / "mersin.net.xml"), withPrograms=True)
        self.indeks_yon, self.kapasite = {}, {}
        for k in self.kavsaklar:
            self.indeks_yon[k] = {}
            for giris, _c, i in ag.getTLS(k).getConnections():
                kenar = giris.getEdge()
                yon = pusula_yonu(kenar)
                self.indeks_yon[k][i] = yon
                self.kapasite[(k, yon)] = round(kenar.getLaneNumber() * IZLEME_M / ARAC_UZUNLUGU_M)

    def baslat(self, senaryo, tohum, tripinfo=None):
        komut = ["sumo", "-n", str(self.sumo / "ag" / "mersin.net.xml"),
                 "-r", str(self.sumo / "talep" / f"{senaryo}.rou.xml"),
                 "-a", str(self.sumo / "sinyal" / "sinyal_planlari.add.xml"),
                 "--seed", str(tohum), "--step-length", "1", "--time-to-teleport", "-1",
                 "--no-step-log", "--no-warnings", "--duration-log.disable"]
        if tripinfo:
            komut += ["--tripinfo-output", str(tripinfo), "--tripinfo-output.write-unfinished", "true"]
        traci.start(komut)
        self.sureler = {k: {p.programID: [f.duration for f in p.phases]
                            for p in traci.trafficlight.getAllProgramLogics(k)} for k in self.kavsaklar}
        self.plan = {}
        for k in self.kavsaklar:
            traci.trafficlight.setProgram(k, "sabit")
            self.plan[k] = "sabit"
        self.t = 0
        self.bekleyen = []                 # (uygulama zamani, kavsak, plan)
        self.pencere = defaultdict(lambda: [0, 0])   # (kavsak, yon) -> [arac ornek, duran ornek]

    def planla(self, kavsak, plan):
        """Karari sistemdeki gecikmeyle uygulanmak uzere siraya koyar."""
        self.bekleyen.append((self.t + KARAR_GECIKMESI_S, kavsak, plan))

    def _uygula(self):
        kalan = []
        for zaman, k, plan in self.bekleyen:
            if zaman > self.t:
                kalan.append((zaman, k, plan))
            elif plan != self.plan[k]:
                faz = traci.trafficlight.getPhase(k)
                gecen = traci.trafficlight.getSpentDuration(k)
                traci.trafficlight.setProgram(k, plan)
                traci.trafficlight.setPhase(k, faz)
                traci.trafficlight.setPhaseDuration(k, max(1.0, self.sureler[k][plan][faz] - gecen))
                self.plan[k] = plan
        self.bekleyen = kalan

    def pencere_ilerle(self):
        """Bir pencere (10 s) ilerler. Donus: ({kavsak: {yon: gosterge}}, {kavsak: ort. kuyruk}, bitti)."""
        bitti = False
        for _ in range(PENCERE_S):
            traci.simulationStep()
            self.t = int(traci.simulation.getTime())
            for arac in traci.simulation.getDepartedIDList():
                if not arac.startswith("engel"):
                    traci.vehicle.subscribe(arac, [tc.VAR_SPEED, tc.VAR_NEXT_TLS])
            for v in traci.vehicle.getAllSubscriptionResults().values():
                sonraki = v[tc.VAR_NEXT_TLS]
                if sonraki and sonraki[0][0] in self.indeks_yon and sonraki[0][2] <= IZLEME_M:
                    p = self.pencere[(sonraki[0][0], self.indeks_yon[sonraki[0][0]][sonraki[0][1]])]
                    p[0] += 1
                    p[1] += v[tc.VAR_SPEED] < 0.1
            self._uygula()
            if traci.simulation.getMinExpectedNumber() <= 0:
                bitti = True
                break
        gosterge, kuyruk = {}, {}
        for k in self.kavsaklar:
            gosterge[k] = {}
            kuyruk[k] = 0.0
            for (kk, yon), kap in self.kapasite.items():
                if kk != k:
                    continue
                arac, duran = self.pencere[(k, yon)]
                gosterge[k][yon] = {"arac_sayisi": arac / PENCERE_S, "kuyruk_uzunlugu": duran / PENCERE_S,
                                    "doluluk": arac / PENCERE_S / kap}
                kuyruk[k] += duran / PENCERE_S
        self.pencere.clear()
        return gosterge, kuyruk, bitti

    def kapat(self):
        traci.close()
