"""Esik tabanli karar mantigi (Kafka'dan bagimsiz, saf Python).

Her pencere icin bir kavsagin kollarina ait gostergeler verilir; motor
  1. ana ve yan yol gruplari icin dolulugun hareketli ortalamasindan yogunluk
     seviyesini (dusuk/orta/yuksek) belirler,
  2. yuksek seviye belirli sayida ardisik pencerede surerse uygun sinyal planini onerir,
  3. hysteresis ve minimum kontrol araligi ile kararsiz plan gecislerini engeller.
"""
from collections import deque
from dataclasses import dataclass, field

DUSUK, ORTA, YUKSEK = "dusuk", "orta", "yuksek"
SIRA = {DUSUK: 0, ORTA: 1, YUKSEK: 2}


@dataclass
class GrupDurumu:
    seviye: str = DUSUK
    yuksek_sayaci: int = 0      # ust uste kac pencere yuksek
    normal_sayaci: int = 0      # ust uste kac pencere yuksek degil
    gecmis: deque = field(default_factory=deque)   # son pencerelerin doluluk degerleri


@dataclass
class KavsakDurumu:
    plan: str
    son_degisim_s: float = -1e9
    gruplar: dict = field(default_factory=lambda: {"ana": GrupDurumu(), "yan": GrupDurumu()})


class KuralMotoru:
    def __init__(self, kurallar):
        self.k = kurallar
        self.e = kurallar["esikler"]
        self.durum = {}

    def sifirla(self):
        self.durum = {}

    def _seviye(self, doluluk, onceki):
        """Hysteresis: yuksekten cikmak icin doluluk cikis esiginin altina inmelidir."""
        if doluluk >= self.e["yuksek"]:
            return YUKSEK
        if onceki == YUKSEK and doluluk >= self.e["yuksekten_cikis"]:
            return YUKSEK
        if doluluk >= self.e["orta"]:
            return ORTA
        return DUSUK

    def degerlendir(self, kavsak, kol_gostergeleri, sim_s):
        """kol_gostergeleri: {yon: {"doluluk": .., "kuyruk_uzunlugu": .., ...}}

        Donus: karar sozlugu (plan, seviyeler, sebep, degisti).
        """
        tanim = self.k["kavsaklar"][kavsak]
        planlar = self.k["planlar"]
        d = self.durum.setdefault(kavsak, KavsakDurumu(plan=planlar["varsayilan"]))

        olcum = {}
        for grup in ("ana", "yan"):
            anlik = max((kol_gostergeleri.get(y, {}).get("doluluk", 0.0) for y in tanim[grup]), default=0.0)
            g = d.gruplar[grup]
            # Kirmizi/yesil dongusunun yarattigi dalgalanmayi gidermek icin hareketli ortalama.
            g.gecmis.append(anlik)
            while len(g.gecmis) > self.k["yumusatma_pencere"]:
                g.gecmis.popleft()
            doluluk = sum(g.gecmis) / len(g.gecmis)
            g.seviye = self._seviye(doluluk, g.seviye)
            if g.seviye == YUKSEK:
                g.yuksek_sayaci += 1
                g.normal_sayaci = 0
            else:
                g.yuksek_sayaci = 0
                g.normal_sayaci += 1
            olcum[grup] = doluluk

        ana, yan = d.gruplar["ana"], d.gruplar["yan"]
        n_yuksek = self.k["ardisik_pencere"]
        n_normal = self.k["normale_donus_pencere"]
        ana_surekli = ana.yuksek_sayaci >= n_yuksek
        yan_surekli = yan.yuksek_sayaci >= n_yuksek

        hedef, sebep = d.plan, "degisiklik yok"
        if ana_surekli and yan_surekli:
            hedef = planlar["ikisi_yuksek"]
            sebep = f"ana ve yan yol {n_yuksek}+ pencere yuksek"
        elif ana_surekli and yan.seviye != YUKSEK:
            hedef = planlar["ana_yuksek"]
            sebep = f"ana yol {ana.yuksek_sayaci} pencere yuksek (doluluk {olcum['ana']:.2f})"
        elif yan_surekli and ana.seviye != YUKSEK:
            hedef = planlar["yan_yuksek"]
            sebep = f"yan yol {yan.yuksek_sayaci} pencere yuksek (doluluk {olcum['yan']:.2f})"
        elif ana.normal_sayaci >= n_normal and yan.normal_sayaci >= n_normal:
            hedef = planlar["varsayilan"]
            sebep = f"yogunluk {n_normal}+ pencere normal"

        degisti = False
        if hedef != d.plan:
            if sim_s - d.son_degisim_s >= self.k["min_kontrol_araligi_s"]:
                d.plan, d.son_degisim_s, degisti = hedef, sim_s, True
            else:
                sebep = f"bekleniyor: minimum kontrol araligi ({hedef} onerildi)"

        seviye = max(ana.seviye, yan.seviye, key=SIRA.get)
        return {
            "kavsak": kavsak, "plan": d.plan, "degisti": degisti, "seviye": seviye,
            "ana_seviye": ana.seviye, "yan_seviye": yan.seviye,
            "ana_doluluk": round(olcum["ana"], 3), "yan_doluluk": round(olcum["yan"], 3),
            "sebep": sebep,
        }
