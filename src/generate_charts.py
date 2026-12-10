import os
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

plt.rcParams["font.family"] = "DejaVu Sans"
plt.rcParams["axes.edgecolor"] = "#CCCCCC"
plt.rcParams["axes.linewidth"] = 0.8

df = pd.read_csv("sonuclar_ozet.csv")
os.makedirs("rapor_grafikleri", exist_ok=True)

scenarios = ["S1_Normal", "S2_Yogun", "S3_Bozulma"]
scenario_labels = ["S1: Normal Trafik", "S2: Yoğun Talep", "S3: Şerit Bozulması"]

fixed_df = df[df["Algoritma"].str.startswith("Fixed-Time")].set_index("Senaryo").loc[scenarios]
adapt_df = df[df["Algoritma"].str.startswith("Threshold-Based")].set_index("Senaryo").loc[scenarios]
pct_df = df[df["Algoritma"].str.startswith("Yuzde_Degisim")].set_index("Senaryo").loc[scenarios]

COLOR_FIXED = "#64748B"
COLOR_ADAPT = "#0284C7"
x = np.arange(len(scenarios))
width = 0.35


def add_bar_labels(ax, rects, fmt="{:.1f}", fontsize=8.5):
    for rect in rects:
        h = rect.get_height()
        ax.annotate(
            fmt.format(h),
            xy=(rect.get_x() + rect.get_width() / 2, h),
            xytext=(0, 3),
            textcoords="offset points",
            ha="center",
            va="bottom",
            fontsize=fontsize,
            fontweight="bold",
            color="#1E293B",
        )


# 1. Ana Trafik Performans Metrikleri (2x2)
fig, axes = plt.subplots(2, 2, figsize=(13, 9), dpi=300)
fig.suptitle(
    "Sabit Zamanlı ve Eşik Tabanlı Adaptif Kontrol Karşılaştırması (3-Seed Ortalaması)",
    fontsize=14,
    fontweight="bold",
    y=0.98,
    color="#0F172A",
)

metrics_grid = [
    ("Ort_Bekleme_sn", "Ortalama Bekleme Süresi (sn)", "{:.1f}", axes[0, 0]),
    ("Ort_Kuyruk", "Ortalama Kuyruk Uzunluğu (araç)", "{:.1f}", axes[0, 1]),
    ("Ort_Seyahat_sn", "Ortalama Seyahat Süresi (sn)", "{:.1f}", axes[1, 0]),
    ("Throughput_Arac", "Throughput - Tamamlanan Araç Sayısı", "{:.0f}", axes[1, 1]),
]

for col_name, title, fmt, ax in metrics_grid:
    vals_f = fixed_df[col_name].astype(float).values
    vals_a = adapt_df[col_name].astype(float).values
    r1 = ax.bar(x - width / 2, vals_f, width, label="Sabit Zamanlı (Fixed-Time)", color=COLOR_FIXED, zorder=3)
    r2 = ax.bar(x + width / 2, vals_a, width, label="Eşik Tabanlı (Threshold-Based)", color=COLOR_ADAPT, zorder=3)
    ax.set_title(title, fontsize=11, fontweight="bold", pad=10, color="#1E293B")
    ax.set_xticks(x)
    ax.set_xticklabels(scenario_labels, fontsize=9.5, fontweight="bold")
    ax.grid(axis="y", linestyle="--", alpha=0.5, zorder=0)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.set_ylim(0, max(vals_f.max(), vals_a.max()) * 1.18)
    add_bar_labels(ax, r1, fmt=fmt)
    add_bar_labels(ax, r2, fmt=fmt)

handles, labels = axes[0, 0].get_legend_handles_labels()
fig.legend(handles, labels, loc="upper center", bbox_to_anchor=(0.5, 0.94), ncol=2, frameon=True, fontsize=10)
plt.tight_layout(rect=[0, 0, 1, 0.90])
plt.savefig("rapor_grafikleri/grafik_1_trafik_performans.png", dpi=300)
plt.close()

# 2. Ortalama Hız ve Toplam Duruş Sayısı
fig, axes = plt.subplots(1, 2, figsize=(13, 5), dpi=300)
fig.suptitle("Ağ Geneli Ortalama Hız ve Toplam Duruş Sayısı Karşılaştırması", fontsize=13, fontweight="bold", y=0.98)

secondary_grid = [
    ("Ort_Hiz_ms", "Ortalama Araç Hızı (m/s)", "{:.2f}", axes[0]),
    ("Toplam_Durus", "Toplam Duruş Sayısı (araç-adım)", "{:.0f}", axes[1]),
]

for col_name, title, fmt, ax in secondary_grid:
    vals_f = fixed_df[col_name].astype(float).values
    vals_a = adapt_df[col_name].astype(float).values
    r1 = ax.bar(x - width / 2, vals_f, width, label="Sabit Zamanlı (Fixed-Time)", color=COLOR_FIXED, zorder=3)
    r2 = ax.bar(x + width / 2, vals_a, width, label="Eşik Tabanlı (Threshold-Based)", color=COLOR_ADAPT, zorder=3)
    ax.set_title(title, fontsize=11, fontweight="bold", pad=10)
    ax.set_xticks(x)
    ax.set_xticklabels(scenario_labels, fontsize=9.5, fontweight="bold")
    ax.grid(axis="y", linestyle="--", alpha=0.5, zorder=0)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    ax.set_ylim(0, max(vals_f.max(), vals_a.max()) * 1.18)
    add_bar_labels(ax, r1, fmt=fmt)
    add_bar_labels(ax, r2, fmt=fmt)

handles, labels = axes[0].get_legend_handles_labels()
fig.legend(handles, labels, loc="upper center", bbox_to_anchor=(0.5, 0.91), ncol=2, frameon=True, fontsize=10)
plt.tight_layout(rect=[0, 0, 1, 0.85])
plt.savefig("rapor_grafikleri/grafik_2_hiz_ve_durus.png", dpi=300)
plt.close()

# 3. Yüzde İyileşme Oranları
fig, ax = plt.subplots(figsize=(12, 6), dpi=300)
pct_cols = ["Ort_Bekleme_sn", "Ort_Kuyruk", "Ort_Seyahat_sn", "Throughput_Arac", "Ort_Hiz_ms", "Toplam_Durus"]
pct_labels = [
    "Ort. Bekleme\n(Düşüş = İyi)",
    "Ort. Kuyruk\n(Düşüş = İyi)",
    "Ort. Seyahat\n(Düşüş = İyi)",
    "Throughput\n(Artış = İyi)",
    "Ort. Hız\n(Artış = İyi)",
    "Toplam Duruş\n(Düşüş = İyi)",
]
x_m = np.arange(len(pct_cols))
w_m = 0.25
colors_sc = ["#0EA5E9", "#F59E0B", "#10B981"]

for idx, (sc, sc_lbl, col_c) in enumerate(zip(scenarios, scenario_labels, colors_sc)):
    vals = [float(str(v).replace("%", "")) for v in pct_df.loc[sc, pct_cols].values]
    rects = ax.bar(x_m + (idx - 1) * w_m, vals, w_m, label=sc_lbl, color=col_c, zorder=3)
    for rect in rects:
        h = rect.get_height()
        ax.annotate(
            f"{h:+.1f}%",
            xy=(rect.get_x() + rect.get_width() / 2, h),
            xytext=(0, 3 if h >= 0 else -11),
            textcoords="offset points",
            ha="center",
            va="bottom" if h >= 0 else "top",
            fontsize=8,
            fontweight="bold",
            color="#1E293B",
        )

ax.axhline(0, color="#334155", linewidth=1.1, zorder=4)
ax.set_title("Senaryo Bazlı Yüzde Değişim Oranları (Threshold-Based vs. Fixed-Time)", fontsize=12.5, fontweight="bold", pad=14)
ax.set_ylabel("Yüzde Değişim (%)", fontsize=10, fontweight="bold")
ax.set_xticks(x_m)
ax.set_xticklabels(pct_labels, fontsize=9, fontweight="bold")
ax.set_ylim(-102, 75)
ax.grid(axis="y", linestyle="--", alpha=0.5, zorder=0)
ax.spines["top"].set_visible(False)
ax.spines["right"].set_visible(False)
ax.legend(loc="lower right", frameon=True, fontsize=9.5)
plt.tight_layout()
plt.savefig("rapor_grafikleri/grafik_3_yuzde_iyilesme.png", dpi=300)
plt.close()

# 4. Sistem Performans Metrikleri
fig, axes = plt.subplots(1, 2, figsize=(12, 4.8), dpi=300)
fig.suptitle("Büyük Veri Akış Hattı Sistem Performans Metrikleri", fontsize=13, fontweight="bold", y=0.98)

vals_f_rec = fixed_df["Islenen_Kayit_Sn"].astype(float).values
vals_a_rec = adapt_df["Islenen_Kayit_Sn"].astype(float).values
r1 = axes[0].bar(x - width / 2, vals_f_rec, width, label="Sabit Zamanlı", color=COLOR_FIXED, zorder=3)
r2 = axes[0].bar(x + width / 2, vals_a_rec, width, label="Eşik Tabanlı", color=COLOR_ADAPT, zorder=3)
axes[0].set_title("İşlenen Kayıt Hızı (kayıt / saniye)", fontsize=11, fontweight="bold", pad=10)
axes[0].set_xticks(x)
axes[0].set_xticklabels(scenario_labels, fontsize=9.5, fontweight="bold")
axes[0].set_ylim(0, max(vals_f_rec.max(), vals_a_rec.max()) * 1.22)
axes[0].grid(axis="y", linestyle="--", alpha=0.5, zorder=0)
axes[0].spines["top"].set_visible(False)
axes[0].spines["right"].set_visible(False)
axes[0].legend(loc="upper left", fontsize=9)
add_bar_labels(axes[0], r1, fmt="{:.1f}")
add_bar_labels(axes[0], r2, fmt="{:.1f}")

vals_lat = adapt_df["Uctan_Uca_Gecikme_ms"].astype(float).values
r3 = axes[1].bar(x, vals_lat, 0.45, color="#0D9488", zorder=3, label="SUMO → Kafka → Spark → TraCI")
axes[1].set_title("Uçtan Uca Karar Uygulama Gecikmesi (ms)", fontsize=11, fontweight="bold", pad=10)
axes[1].set_xticks(x)
axes[1].set_xticklabels(scenario_labels, fontsize=9.5, fontweight="bold")
axes[1].set_ylim(0, vals_lat.max() * 1.22)
axes[1].grid(axis="y", linestyle="--", alpha=0.5, zorder=0)
axes[1].spines["top"].set_visible(False)
axes[1].spines["right"].set_visible(False)
axes[1].legend(loc="upper left", fontsize=9)
add_bar_labels(axes[1], r3, fmt="{:.0f} ms")

plt.tight_layout(rect=[0, 0, 1, 0.92])
plt.savefig("rapor_grafikleri/grafik_4_sistem_metrikleri.png", dpi=300)
plt.close()

print("4 grafik 'rapor_grafikleri' klasörüne kaydedildi!")
