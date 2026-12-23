"""deney_sonuclari.csv dosyasindan karsilastirma grafiklerini uretir.

Calistirma (pandas ve matplotlib kurulu ortamda):
    python grafik_uret.py
"""
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

BURASI = Path(__file__).resolve().parent
SABIT, ADAPTIF = "#257de0", "#f47230"
METIN, IKINCIL, IZGARA = "#191919", "#666666", "#e6e6e6"
SENARYO_ADI = {"S1": "S1\nNormal", "S2": "S2\nYüksek yoğunluk", "S3": "S3\nBozulma"}
METRIKLER = [
    ("ort_bekleme_s", "Ortalama bekleme süresi (s)", 1),
    ("ort_kuyruk_arac", "Ortalama kuyruk uzunluğu (araç)", 1),
    ("ort_seyahat_s", "Ortalama seyahat süresi (s)", 0),
    ("tamamlanan_arac", "Throughput (tamamlanan araç)", 0),
    ("ort_hiz_kmh", "Ortalama hız (km/sa)", 1),
    ("ort_durus_sayisi", "Ortalama duruş sayısı", 2),
]

plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 9, "text.color": METIN,
                     "axes.labelcolor": IKINCIL, "xtick.color": IKINCIL, "ytick.color": IKINCIL})


def cubuk(ax, veri, alan, baslik, ondalik):
    ort = veri.groupby(["senaryo", "kontrol"])[alan].mean().unstack()
    en_az = veri.groupby(["senaryo", "kontrol"])[alan].min().unstack()
    en_cok = veri.groupby(["senaryo", "kontrol"])[alan].max().unstack()
    senaryolar = list(ort.index)
    g = 0.36
    for i, s in enumerate(senaryolar):
        for j, (k, renk) in enumerate((("sabit", SABIT), ("adaptif", ADAPTIF))):
            x = i + (j - 0.5) * (g + 0.03)
            d = ort.loc[s, k]
            ax.bar(x, d, width=g, color=renk, label={"sabit": "Sabit zamanlı", "adaptif": "Eşik tabanlı adaptif"}[k] if i == 0 else None)
            ax.plot([x, x], [en_az.loc[s, k], en_cok.loc[s, k]], color=METIN, lw=1, solid_capstyle="butt")
            ax.text(x, en_cok.loc[s, k], f"{d:.{ondalik}f}", ha="center", va="bottom", fontsize=8, color=METIN)
        fark = (ort.loc[s, "adaptif"] - ort.loc[s, "sabit"]) / ort.loc[s, "sabit"] * 100
        ax.text(i, -0.19, f"{fark:+.1f}%", transform=ax.get_xaxis_transform(), ha="center", va="top",
                fontsize=8.5, color=METIN, fontweight="bold")
    ax.set_xticks(range(len(senaryolar)), [SENARYO_ADI[s] for s in senaryolar])
    ax.set_title(baslik, loc="left", fontsize=10, color=METIN, pad=8)
    ax.set_ylim(0, en_cok.values.max() * 1.15)
    ax.grid(axis="y", color=IZGARA, lw=0.8)
    ax.set_axisbelow(True)
    for kenar in ("top", "right", "left"):
        ax.spines[kenar].set_visible(False)
    ax.spines["bottom"].set_color(IZGARA)
    ax.tick_params(length=0)


def main():
    veri = pd.read_csv(BURASI / "deney_sonuclari.csv")
    veri["ort_hiz_kmh"] = veri["ort_hiz_ms"] * 3.6

    fig, eksenler = plt.subplots(2, 3, figsize=(13, 7.6))
    for ax, (alan, baslik, ondalik) in zip(eksenler.ravel(), METRIKLER):
        cubuk(ax, veri, alan, baslik, ondalik)
    tutamac, etiket = eksenler[0, 0].get_legend_handles_labels()
    fig.legend(tutamac, etiket, loc="upper right", ncol=2, frameon=False, fontsize=9.5, bbox_to_anchor=(0.985, 0.985))
    fig.suptitle("Sabit zamanlı ve eşik tabanlı adaptif kontrol karşılaştırması", x=0.02, ha="left",
                 fontsize=13, color=METIN, fontweight="bold")
    fig.text(0.02, 0.925, "Çubuk: 3 tohum ortalaması · dikey çizgi: tohumlar arası en düşük–en yüksek · "
             "kalın yüzde: adaptifin sabite göre değişimi", fontsize=9, color=IKINCIL)
    fig.tight_layout(rect=(0, 0, 1, 0.91), h_pad=3.2, w_pad=2.5)
    fig.savefig(BURASI / "karsilastirma.png", dpi=150, facecolor="white")
    print("Uretildi: karsilastirma.png")


if __name__ == "__main__":
    main()
