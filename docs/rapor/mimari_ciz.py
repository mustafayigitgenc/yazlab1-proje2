"""Sistem mimarisi cizimini uretir (docs/mimari.png)."""
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

METIN, IKINCIL = "#191919", "#666666"
RENK = {"veri": "#e8f1fd", "analiz": "#fdeee6", "karar": "#eeeafc", "depo": "#fdf4dc", "gorsel": "#e2f6f1"}
KENAR = {"veri": "#257de0", "analiz": "#f47230", "karar": "#6a4ce2", "depo": "#d28e05", "gorsel": "#00a888"}

fig, ax = plt.subplots(figsize=(12.5, 6.2))
ax.set_xlim(0, 125); ax.set_ylim(0, 62); ax.axis("off")


def kutu(x, y, w, h, baslik, alt, tur):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.3,rounding_size=1.2",
                                fc=RENK[tur], ec=KENAR[tur], lw=1.4))
    ax.text(x + w / 2, y + h - 3.2, baslik, ha="center", va="center", fontsize=10.5, fontweight="bold", color=METIN)
    ax.text(x + w / 2, y + (h - 5.5) / 2, alt, ha="center", va="center", fontsize=8.2, color=IKINCIL, linespacing=1.35)
    return (x, y, w, h)


def ok(p, q, etiket="", egri=0.0, ey=1.6, ex=0.0, renk=METIN, stil="-"):
    ax.add_patch(FancyArrowPatch(p, q, arrowstyle="-|>", mutation_scale=13, lw=1.3, color=renk,
                                 linestyle=stil, connectionstyle=f"arc3,rad={egri}"))
    if etiket:
        ax.text((p[0] + q[0]) / 2 + ex, (p[1] + q[1]) / 2 + ey, etiket, ha="center", va="center",
                fontsize=7.6, color=renk, family="DejaVu Sans Mono")


osm = kutu(2, 40, 17, 14, "OpenStreetMap", "Gerçek yol geometrisi\nMersin, GMK Bulvarı\nK1 – K2 – K3", "veri")
sim = kutu(25, 40, 21, 14, "simulator", "SUMO + TraCI\naraç verisi üretir\nkararları uygular", "veri")
kaf1 = kutu(53, 40, 17, 14, "Apache Kafka", "ham veri akışı", "veri")
spk = kutu(77, 40, 21, 14, "Spark Structured\nStreaming", "\n2,5 s pencerelerde\nkol göstergeleri", "analiz")
kar = kutu(104, 40, 19, 14, "karar servisi", "seviye + eşik kuralları\nhysteresis\nmin. kontrol aralığı", "karar")
ch = kutu(53, 6, 21, 14, "ClickHouse", "göstergeler, kararlar\ngecikme, koşu özetleri", "depo")
gr = kutu(83, 6, 23, 14, "Grafana", "canlı izleme panosu\ndeneysel karşılaştırma", "gorsel")

ok((19.6, 47), (24.4, 47))
ok((46.6, 47), (52.4, 47), "trafik.arac", ey=-10.2)
ok((70.6, 47), (76.4, 47))
ok((98.6, 47), (103.4, 47), "trafik.gostergeler", ey=-10.2)
# geri besleme
ax.add_patch(FancyArrowPatch((113.5, 39.4), (113.5, 30), arrowstyle="-", lw=1.3, color=KENAR["karar"]))
ax.add_patch(FancyArrowPatch((113.5, 30), (35.5, 30), arrowstyle="-", lw=1.3, color=KENAR["karar"]))
ax.add_patch(FancyArrowPatch((35.5, 30), (35.5, 39.4), arrowstyle="-|>", mutation_scale=13, lw=1.3, color=KENAR["karar"]))
ax.text(88, 27.2, "trafik.kararlar  →  sinyal planı güncelleme (kapalı çevrim)", ha="center", fontsize=8.2,
        color=KENAR["karar"], fontweight="bold")
# depolama
ax.add_patch(FancyArrowPatch((61.5, 39.4), (61.5, 20.6), arrowstyle="-|>", mutation_scale=13, lw=1.3,
                             color=KENAR["depo"], linestyle=(0, (4, 3))))
ax.text(48.5, 24.0, "gostergeler · ag\nuygulama · durum\nkosu_ozet", ha="center", va="center", fontsize=7.4,
        color=KENAR["depo"], family="DejaVu Sans Mono")
ok((74.6, 13), (82.4, 13))

ax.text(2, 59.5, "Analiz katmanı (Spark), karar katmanı (karar servisi) ve kontrol katmanı (simulator) ayrı servislerdir; "
        "tümü Docker Compose ile başlatılır.", fontsize=8.6, color=IKINCIL)
fig.savefig(Path(__file__).resolve().parent.parent / "mimari.png", dpi=170, facecolor="white", bbox_inches="tight")
print("ok")
