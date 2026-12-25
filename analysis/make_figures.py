"""
make_figures.py - rapor için veri keşfi (EDA) ve değerlendirme grafiklerini üretir.

Girdiler : data/ai4i2020.csv, output/metrics.json, output/test_predictions.csv,
           output/stream_*.csv (akıştan sonra PostgreSQL'den aktarılır, isteğe bağlı)
Çıktılar : analysis/figures/*.png ve analysis/figures/eda_summary.json

Bilgisayarda çalıştırılır (pandas, numpy, matplotlib gerekir):  python analysis/make_figures.py
"""
import json
import os

import matplotlib

# Pencere açmadan doğrudan dosyaya çiz
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

# Proje, grafik ve sonuç klasörleri
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FIG = os.path.join(ROOT, "analysis", "figures")
OUT = os.path.join(ROOT, "output")
os.makedirs(FIG, exist_ok=True)

# Grafiklerde kullanılan renkler
INK, MUTED, GRID = "#1f2933", "#6b7280", "#e5e7eb"
OK, FAIL, ACC2, ACC3 = "#2f6f9f", "#d1495b", "#edae49", "#00798c"
# Bütün grafiklerin ortak yazı ve eksen görünümü
plt.rcParams.update({
    "font.family": "DejaVu Sans", "font.size": 9.5, "axes.edgecolor": "#9ca3af",
    "axes.labelcolor": INK, "xtick.color": MUTED, "ytick.color": MUTED,
    "axes.spines.top": False, "axes.spines.right": False, "axes.grid": True,
    "grid.color": GRID, "grid.linewidth": 0.8, "axes.axisbelow": True,
    "axes.titleweight": "bold", "axes.titlesize": 10.5, "axes.titlecolor": INK,
    "legend.frameon": False, "savefig.dpi": 200, "savefig.bbox": "tight",
})


# Grafiği PNG olarak kaydeder ve kapatır
def save(fig, name):
    fig.savefig(os.path.join(FIG, name))
    plt.close(fig)
    print("  wrote", name)


# ---------------------------------------------------------------- veri
# Ham veriyi oku, sütun adlarını kısalt
raw = pd.read_csv(os.path.join(ROOT, "data", "ai4i2020.csv"), encoding="utf-8-sig")
df = raw.rename(columns={
    "UDI": "udi", "Product ID": "product_id", "Type": "type",
    "Air temperature [K]": "air_temp_k", "Process temperature [K]": "process_temp_k",
    "Rotational speed [rpm]": "rot_speed_rpm", "Torque [Nm]": "torque_nm",
    "Tool wear [min]": "tool_wear_min", "Machine failure": "machine_failure",
    "TWF": "twf", "HDF": "hdf", "PWF": "pwf", "OSF": "osf", "RNF": "rnf"})
# Modeldeki üç özelliğin aynısını hesapla
df["temp_diff_k"] = df.process_temp_k - df.air_temp_k
df["power_w"] = df.torque_nm * df.rot_speed_rpm * 2 * np.pi / 60
df["strain_nm_min"] = df.tool_wear_min * df.torque_nm
# Arıza türü sütunları
modes = ["twf", "hdf", "pwf", "osf", "rnf"]

# Veri özeti: satır, eksik değer, tekrar, arıza oranı ve türleri
summary = {
    "rows": int(len(df)), "columns": int(raw.shape[1]),
    "missing_values": int(raw.isna().sum().sum()),
    "duplicate_rows": int(raw.duplicated().sum()),
    "unique_product_ids": int(df.product_id.nunique()),
    "failures": int(df.machine_failure.sum()),
    "failure_rate": float(df.machine_failure.mean()),
    "type_counts": df.type.value_counts().to_dict(),
    "failure_rate_by_type": df.groupby("type").machine_failure.mean().round(4).to_dict(),
    # Her arıza türünden kaç tane var
    "mode_counts": {m.upper(): int(df[m].sum()) for m in modes},
    # Arıza var ama türü yok / tür işaretli ama arıza yok
    "failure_without_mode": int(((df.machine_failure == 1) & (df[modes].sum(axis=1) == 0)).sum()),
    "mode_without_failure": int(((df.machine_failure == 0) & (df[modes].sum(axis=1) > 0)).sum()),
    "multi_mode_failures": int((df[modes].sum(axis=1) > 1).sum()),
    "modes_flagged_without_failure": {m.upper(): int(((df.machine_failure == 0) & (df[m] == 1)).sum())
                                      for m in modes},
    # Sayısal sütunların ortalama, en küçük, en büyük gibi değerleri
    "describe": df[["air_temp_k", "process_temp_k", "rot_speed_rpm", "torque_nm",
                    "tool_wear_min", "temp_diff_k", "power_w", "strain_nm_min"]]
    .describe().round(2).to_dict(),
}
# Özeti eda_summary.json dosyasına yaz
with open(os.path.join(FIG, "eda_summary.json"), "w") as f:
    json.dump(summary, f, indent=2)
print("EDA summary:", {k: v for k, v in summary.items() if k != "describe"})

# ---------------------------------------------------------------- 1. hedef ve arıza türleri
fig, axes = plt.subplots(1, 3, figsize=(10, 2.9), gridspec_kw={"width_ratios": [1, 1.4, 1.1]})
# Sol: arızalı ve normal kayıt sayısı
ax = axes[0]
counts = df.machine_failure.value_counts().sort_index()
bars = ax.bar(["no failure", "failure"], counts.values, color=[OK, FAIL], width=0.6)
for b, v in zip(bars, counts.values):
    ax.text(b.get_x() + b.get_width() / 2, v + 120, f"{v:,}\n({v / len(df):.1%})",
            ha="center", va="bottom", fontsize=8.5, color=INK)
ax.set_ylim(0, 11800)
ax.set_title("Target: machine failure")
ax.set_ylabel("rows")
# Orta: arıza türlerinin sayısı
ax = axes[1]
mc = pd.Series(summary["mode_counts"]).sort_values()
ax.barh(mc.index, mc.values, color=FAIL)
for i, v in enumerate(mc.values):
    ax.text(v + 2, i, str(v), va="center", fontsize=8.5, color=INK)
ax.set_title("Failure modes (a row can have several)")
ax.set_xlabel("rows")
ax.set_xlim(0, mc.max() * 1.18)
# Sağ: ürün tipine göre arıza oranı
ax = axes[2]
rate = df.groupby("type").machine_failure.mean().reindex(["L", "M", "H"])
n = df.type.value_counts().reindex(["L", "M", "H"])
ax.bar([f"{t}\n(n={n[t]:,})" for t in rate.index], rate.values * 100, color=[ACC2, ACC3, OK], width=0.6)
for i, v in enumerate(rate.values):
    ax.text(i, v * 100 + 0.08, f"{v:.2%}", ha="center", fontsize=8.5, color=INK)
ax.set_title("Failure rate by product type")
ax.set_ylabel("%")
ax.set_ylim(0, rate.max() * 100 * 1.25)
fig.tight_layout()
save(fig, "fig_target.png")

# ---------------------------------------------------------------- 2. dağılımlar
cols = [("air_temp_k", "Air temperature [K]"), ("process_temp_k", "Process temperature [K]"),
        ("rot_speed_rpm", "Rotational speed [rpm]"), ("torque_nm", "Torque [Nm]"),
        ("tool_wear_min", "Tool wear [min]"), ("temp_diff_k", "Process − air temp. [K]"),
        ("power_w", "Power [W]"), ("strain_nm_min", "Tool wear × torque [Nm·min]")]
fig, axes = plt.subplots(2, 4, figsize=(10, 4.6))
# Her özellik için normal ve arızalı kayıtların dağılımını üst üste çiz
for ax, (c, label) in zip(axes.ravel(), cols):
    # Uç değerler grafiği bozmasın diye en uçtaki %0,1'lik kısımlar gösterilmez
    lo, hi = df[c].quantile(0.001), df[c].quantile(0.999)
    bins = np.linspace(lo, hi, 40)
    ax.hist(df.loc[df.machine_failure == 0, c], bins=bins, density=True, color=OK, alpha=0.55,
            label="no failure")
    ax.hist(df.loc[df.machine_failure == 1, c], bins=bins, density=True, color=FAIL, alpha=0.65,
            label="failure")
    ax.set_title(label, fontsize=9)
    ax.set_yticks([])
    ax.grid(False)
axes[0, 0].legend(loc="upper left", fontsize=7.5)
fig.suptitle("Density of each feature for normal readings and failures "
             "(bottom row: engineered features)", fontsize=10, color=INK, y=1.0)
fig.tight_layout()
save(fig, "fig_distributions.png")

# ---------------------------------------------------------------- 3. tork ve devir
fig, ax = plt.subplots(figsize=(6.4, 3.9))
# Normal kayıtlar arka planda soluk noktalar
norm = df[df.machine_failure == 0]
ax.scatter(norm.rot_speed_rpm, norm.torque_nm, s=3, color="#9fb7cc", alpha=0.5, label="no failure",
           rasterized=True)
# Her arıza türü ayrı renk ve şekille gösterilir
styles = {"pwf": (FAIL, "o", "power failure (PWF)"), "osf": (ACC2, "s", "overstrain (OSF)"),
          "hdf": (ACC3, "^", "heat dissipation (HDF)"), "twf": ("#6d597a", "D", "tool wear (TWF)")}
for m, (col, mk, lab) in styles.items():
    s = df[df[m] == 1]
    ax.scatter(s.rot_speed_rpm, s.torque_nm, s=14, color=col, marker=mk, label=lab,
               edgecolor="white", linewidth=0.3)
# Güç sınırları (3,5 kW ve 9 kW) kesikli eğrilerle çizilir
rpm = np.linspace(1150, 2900, 200)
for p in (3500, 9000):
    ax.plot(rpm, p * 60 / (2 * np.pi * rpm), color=INK, lw=0.9, ls="--")
ax.text(2120, 8.0, "P = 3.5 kW", fontsize=8, color=INK)
ax.text(1900, 9000 * 60 / (2 * np.pi * 1900) + 2, "P = 9 kW", fontsize=8, color=INK)
ax.set_xlim(1150, 2900)
ax.set_ylim(0, 80)
ax.set_xlabel("Rotational speed [rpm]")
ax.set_ylabel("Torque [Nm]")
ax.set_title("Failures cluster at the edges of the operating range")
ax.legend(loc="upper right", fontsize=7.5, markerscale=1.3)
fig.tight_layout()
save(fig, "fig_torque_rpm.png")

# ---------------------------------------------------------------- 4. korelasyon
corr_cols = ["air_temp_k", "process_temp_k", "rot_speed_rpm", "torque_nm", "tool_wear_min",
             "temp_diff_k", "power_w", "strain_nm_min", "machine_failure"]
labels = ["air temp", "process temp", "rot. speed", "torque", "tool wear", "temp diff",
          "power", "strain", "FAILURE"]
# Pearson korelasyonu: -1 ters, 0 doğrusal ilişki yok, +1 aynı yönde
corr = df[corr_cols].corr().values
fig, ax = plt.subplots(figsize=(5.6, 4.6))
im = ax.imshow(corr, cmap="RdBu_r", vmin=-1, vmax=1)
ax.set_xticks(range(len(labels)), labels, rotation=45, ha="right")
ax.set_yticks(range(len(labels)), labels)
ax.grid(False)
# Her hücreye değerini yaz
for i in range(len(labels)):
    for j in range(len(labels)):
        ax.text(j, i, f"{corr[i, j]:.2f}", ha="center", va="center", fontsize=7,
                color="white" if abs(corr[i, j]) > 0.6 else INK)
fig.colorbar(im, ax=ax, shrink=0.8)
ax.set_title("Pearson correlation")
fig.tight_layout()
save(fig, "fig_correlation.png")

# ---------------------------------------------------------------- değerlendirme grafikleri
metrics_path = os.path.join(OUT, "metrics.json")
pred_path = os.path.join(OUT, "test_predictions.csv")
# Model eğitilmişse test sonuçlarını oku
if os.path.exists(metrics_path) and os.path.exists(pred_path):
    with open(metrics_path) as f:
        M = json.load(f)
    tp = pd.read_csv(pred_path)
    # y: gerçek etiket, p: arıza skoru
    y, p = tp.machine_failure.values, tp.prob.values
    thr = M["threshold"]

    # Kayıtları skoru yüksekten düşüğe sırala
    order = np.argsort(-p)
    ys = y[order]
    # Eşik düştükçe biriken doğru ve yanlış alarmlar
    tps, fps = np.cumsum(ys), np.cumsum(1 - ys)
    P, N = ys.sum(), len(ys) - ys.sum()
    # ROC ve precision-recall eğrilerinin noktaları
    tpr, fpr = np.r_[0, tps / P], np.r_[0, fps / N]
    prec, rec = tps / (tps + fps), tps / P

    fig, axes = plt.subplots(1, 3, figsize=(10, 3.1))
    # Sol: ROC eğrisi
    ax = axes[0]
    ax.plot(fpr, tpr, color=OK, lw=2)
    ax.plot([0, 1], [0, 1], color=MUTED, lw=0.8, ls="--")
    ax.set_title(f"ROC curve (AUC = {M['test_auc_roc']:.3f})")
    ax.set_xlabel("false positive rate")
    ax.set_ylabel("true positive rate")
    # Orta: precision-recall eğrisi ve seçilen eşiğin noktası
    ax = axes[1]
    ax.plot(rec, prec, color=FAIL, lw=2)
    ax.axhline(P / len(ys), color=MUTED, lw=0.8, ls="--")
    ax.text(0.02, P / len(ys) + 0.03, f"random = {P / len(ys):.3f}", fontsize=8, color=MUTED)
    t = M["test_at_threshold"]
    ax.scatter([t["recall"]], [t["precision"]], color=INK, zorder=5, s=25)
    ax.annotate(f"threshold {thr:.2f}", (t["recall"], t["precision"]), xytext=(-70, -22),
                textcoords="offset points", fontsize=8, arrowprops={"arrowstyle": "-", "color": INK})
    ax.set_ylim(0, 1.03)
    ax.set_title(f"Precision-recall (AUC-PR = {M['test_auc_pr']:.3f})")
    ax.set_xlabel("recall")
    ax.set_ylabel("precision")
    # Sağ: eşik değiştikçe precision, recall ve F1
    ax = axes[2]
    ts = np.linspace(0.05, 0.95, 91)
    pr_, re_, f1_ = [], [], []
    # Her eşik için değerleri yeniden hesapla
    for th in ts:
        pred = p >= th
        tpv = (pred & (y == 1)).sum()
        pv = pred.sum()
        a = tpv / pv if pv else 0
        b = tpv / P
        pr_.append(a)
        re_.append(b)
        f1_.append(2 * a * b / (a + b) if a + b else 0)
    ax.plot(ts, pr_, color=OK, lw=1.6, label="precision")
    ax.plot(ts, re_, color=FAIL, lw=1.6, label="recall")
    ax.plot(ts, f1_, color=INK, lw=2, label="F1")
    # Doğrulamada seçilen eşiği (0,84) dikey çizgiyle göster
    ax.axvline(thr, color=MUTED, ls="--", lw=0.9)
    ax.text(thr + 0.01, 0.05, "chosen on\nvalidation", fontsize=7.5, color=MUTED)
    ax.set_ylim(0, 1.03)
    ax.set_xlabel("decision threshold")
    ax.set_title("Test metrics vs threshold")
    ax.legend(fontsize=7.5, loc="lower center")
    fig.tight_layout()
    save(fig, "fig_roc_pr.png")

    # karışıklık matrisi
    cm = np.array([[t["tn"], t["fp"]], [t["fn"], t["tp"]]])
    fig, ax = plt.subplots(figsize=(3.4, 2.9))
    # Logaritmik renk: 2.880 ile 18 aynı grafikte ayırt edilebilsin
    ax.imshow(cm, cmap="Blues", norm=matplotlib.colors.LogNorm(vmin=1, vmax=cm.max()))
    for i in range(2):
        for j in range(2):
            ax.text(j, i, f"{cm[i, j]:,}", ha="center", va="center", fontsize=13,
                    color="white" if cm[i, j] > 500 else INK, fontweight="bold")
    ax.set_xticks([0, 1], ["normal", "failure"])
    ax.set_yticks([0, 1], ["normal", "failure"])
    ax.set_xlabel("predicted")
    ax.set_ylabel("actual")
    ax.grid(False)
    ax.set_title(f"Test set (n = {len(y):,}), thr = {thr:.2f}")
    fig.tight_layout()
    save(fig, "fig_confusion.png")

    # üç modelin karşılaştırması
    comp = pd.DataFrame(M["comparison"])
    fig, ax = plt.subplots(figsize=(6.2, 2.8))
    xs = np.arange(len(comp))
    wbar = 0.2
    # Her model için dört ölçüm yan yana çubuk
    for k, (col, lab, colr) in enumerate([("cv_auc_pr", "CV AUC-PR", "#9fb7cc"),
                                         ("val_auc_pr", "validation AUC-PR", OK),
                                         ("val_auc_roc", "validation AUC-ROC", ACC3),
                                         ("val_f1", "validation F1", FAIL)]):
        bars = ax.bar(xs + (k - 1.5) * wbar, comp[col], wbar, label=lab, color=colr)
        for b, v in zip(bars, comp[col]):
            ax.text(b.get_x() + b.get_width() / 2, v + 0.01, f"{v:.2f}", ha="center",
                    fontsize=6.8, color=INK)
    ax.set_xticks(xs, comp.model)
    ax.set_ylim(0, 1.12)
    ax.legend(fontsize=7.5, ncol=4, loc="upper center", bbox_to_anchor=(0.5, 1.2))
    ax.set_title("Model selection on the history data", pad=26)
    fig.tight_layout()
    save(fig, "fig_models.png")

    # özellik önemi
    key = "feature_importance" if "feature_importance" in M else "feature_coefficient"
    # Ağaç modellerinde önem, lojistik regresyonda katsayı çizilir
    fi = pd.DataFrame(M[key], columns=["feature", "value"])
    fi["feature"] = fi.feature.replace({"type=__unknown": "type=unseen"})
    fi = fi.iloc[::-1]
    fig, ax = plt.subplots(figsize=(5.4, 3.0))
    # Kendi hesapladığımız özellikler kırmızı gösterilir
    ax.barh(fi.feature, fi.value, color=[FAIL if f in ("temp_diff_k", "power_w", "strain_nm_min")
                                         else OK for f in fi.feature])
    ax.set_title(f"{M['selected_model']}: feature {key.split('_')[1]} "
                 "(red = engineered)")
    fig.tight_layout()
    save(fig, "fig_importance.png")

    # arıza türüne göre yakalama
    fm = M["failure_mode_detection"]
    names = list(fm.keys())
    # Yakalanan ve toplam arıza sayıları
    det = [fm[k]["detected"] for k in names]
    tot = [fm[k]["failures"] for k in names]
    fig, ax = plt.subplots(figsize=(4.6, 2.6))
    ax.bar(names, tot, color="#e5c3c8", label="real failures in test set")
    ax.bar(names, det, color=FAIL, width=0.5, label="detected (alert)")
    for i, (d, tt) in enumerate(zip(det, tot)):
        ax.text(i, tt + 0.6, f"{d}/{tt}", ha="center", fontsize=8.5, color=INK)
    ax.set_ylim(0, max(tot) * 1.25)
    ax.legend(fontsize=7.5)
    ax.set_title("Detection per failure mode (test set)")
    fig.tight_layout()
    save(fig, "fig_modes_detected.png")
else:
    print("  (no metrics.json yet - evaluation figures skipped)")

# ---------------------------------------------------------------- canlı akış grafikleri
lat_path = os.path.join(OUT, "stream_batches.csv")
# Akış sonuçları dışarı aktarılmışsa çiz (export_run.py)
if os.path.exists(lat_path):
    b = pd.read_csv(lat_path, parse_dates=["finished_at"])
    b = b.sort_values("batch_id")
    fig, axes = plt.subplots(1, 3, figsize=(10, 2.7))
    # Sol: her gruptaki satır sayısı
    ax = axes[0]
    ax.hist(b.num_rows, bins=range(0, int(b.num_rows.max()) + 2), color=OK)
    ax.set_title("Rows per micro-batch")
    ax.set_xlabel("rows")
    # Orta: grubun işlem süresi
    ax = axes[1]
    ax.hist(b.duration_ms, bins=30, color="#6d597a")
    ax.set_title(f"Batch time (median {b.duration_ms.median():.0f} ms)")
    ax.set_xlabel("ms")
    # Sağ: grubun ortalama gecikmesi (saniye)
    ax = axes[2]
    ax.hist(b.avg_latency_ms / 1000, bins=30, color=ACC3)
    ax.set_title(f"Latency per batch (median {b.avg_latency_ms.median() / 1000:.2f} s)")
    ax.set_xlabel("seconds (send → stored)")
    fig.tight_layout()
    save(fig, "fig_stream_batches.png")
