# T1 ve T2 sonuç CSV'lerinden grafikler + bulgu cümleleri
from pathlib import Path
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

A = Path(__file__).resolve().parent
t1 = pd.read_csv(A / "sonuc_t1_bolge_saat.csv", encoding="utf-8")
t2 = pd.read_csv(A / "sonuc_t2_sensor_anomali.csv", encoding="utf-8")
plt.rcParams.update({"font.size": 10, "axes.spines.top": False, "axes.spines.right": False})
tr = lambda x, n=2: f"{x:.{n}f}".replace(".", ",")

# ---- Şekil 1: T1
bolgeler = sorted(t1["bolge"].unique())
renk = plt.get_cmap("tab10")
fig, ax = plt.subplots(1, 2, figsize=(14, 5.5))
for i, b in enumerate(bolgeler):
    d = t1[t1["bolge"] == b].sort_values("saat")
    ax[0].plot(d["saat"], d["ort_sicaklik"], marker="o", ms=3, color=renk(i), label=b)
    ax[1].plot(d["saat"], d["ort_titresim"], marker="o", ms=3, color=renk(i), label=b)
for a, y in zip(ax, ["Ortalama sıcaklık (°C)", "Ortalama titreşim (veri setindeki ölçek, birimsiz)"]):
    a.set_xlabel("Saat (Türkiye saati, 0–23)"); a.set_ylabel(y)
    a.set_xticks(range(0, 24, 2)); a.grid(alpha=.3)
ax[0].set_title("Şekil 1a — Bölgeye göre saatlik ortalama sıcaklık")
ax[1].set_title("Şekil 1b — Bölgeye göre saatlik ortalama titreşim")
ax[0].legend(title="Bölge", fontsize=8, ncol=2)
fig.tight_layout()
fig.savefig(A / "grafik_t1_bolge_saat.png", dpi=150)
plt.close(fig)

satir = []
for b in bolgeler:
    d = t1[t1["bolge"] == b]
    z = d.loc[d["ort_sicaklik"].idxmax()]; k = d.loc[d["ort_sicaklik"].idxmin()]
    satir.append((b, int(z["saat"]), z["ort_sicaklik"], int(k["saat"]), k["ort_sicaklik"]))
pk = [s[1] for s in satir]; gen = [s[2] - s[4] for s in satir]
ds = t1.groupby("saat")["ort_titresim"].mean()
t1_bulgu = (f"Şekil 1: Tüm {len(bolgeler)} bölgede günlük sıcaklık tepesi Türkiye saatiyle " +
            (f"{min(pk)}:00'te" if min(pk)==max(pk) else f"{min(pk)}:00–{max(pk)}:00 arasında") + " (" + ", ".join(f"{s[0]} {s[1]}:00" for s in satir) + ") "
            + f"ve günlük genlik {tr(min(gen))}–{tr(max(gen))} °C; "
            f"titreşim ortalaması en yüksek saat {ds.idxmax()}:00 ({tr(ds.max(),4)}), en düşük {ds.idxmin()}:00 ({tr(ds.min(),4)}).")

# ---- Şekil 2: T2
t2 = t2.sort_values("sensor_id")
t2["vurgu"] = t2["model"] == "TX-200"
mod = t2.groupby("model").agg(olay=("olay", "sum"), an=("anomali", "sum"))
mod["oran"] = mod["an"] / mod["olay"] * 100
mod = mod.sort_values("oran", ascending=False)
fig, ax = plt.subplots(1, 2, figsize=(14, 5.5), gridspec_kw={"width_ratios": [3, 1.3]})
yuksek = t2["anomali_orani"] > 0.01
cols = ["#d62728" if y else ("#ff9f40" if v else "#9aa5b1") for y, v in zip(yuksek, t2["vurgu"])]
ax[0].bar(range(len(t2)), t2["anomali_orani"] * 100, color=cols, width=0.9)
ax[0].set_xticks(range(0, len(t2), 10)); ax[0].set_xticklabels(t2["sensor_id"].iloc[::10], rotation=60, ha="right", fontsize=7)
ax[0].set_xlabel("Sensör (sensor-001 … sensor-200)"); ax[0].set_ylabel("Anomali oranı (%)")
ax[0].set_title("Şekil 2a — Sensör başına anomali oranı (kırmızı: sensor-060…069, turuncu: diğer TX-200)")
ax[0].grid(axis="y", alpha=.3)
mc = ["#d62728" if m == "TX-200" else "#9aa5b1" for m in mod.index]
ax[1].bar(mod.index, mod["oran"], color=mc)
for i, v in enumerate(mod["oran"]):
    ax[1].text(i, v, f"%{tr(v)}", ha="center", va="bottom", fontsize=8)
ax[1].set_xlabel("Sensör modeli"); ax[1].set_ylabel("Anomali oranı (%, toplam anomali ÷ toplam olay)")
ax[1].set_title("Şekil 2b — Modele göre anomali oranı"); ax[1].grid(axis="y", alpha=.3)
fig.tight_layout()
fig.savefig(A / "grafik_t2_anomali.png", dpi=150)
plt.close(fig)

tx = t2[t2["vurgu"]]; di = t2[~t2["vurgu"]]
r_tx = tx["anomali"].sum() / tx["olay"].sum() * 100
dm = mod.drop("TX-200")["oran"]
yk = t2[yuksek]; tx_d = tx[~tx["anomali_orani"].gt(0.01)]
r_yk = yk["anomali"].sum() / yk["olay"].sum() * 100
r_td = tx_d["anomali"].sum() / tx_d["olay"].sum() * 100
ids = sorted(yk["sensor_id"])
t2_bulgu = (f"Şekil 2: Model TX-200'ün anomali oranı %{tr(r_tx)}, diğer dört modelde %{tr(dm.min())}–%{tr(dm.max())}; "
            f"ancak fark modelin tamamından değil {ids[0]}…{ids[-1]} aralığındaki {len(yk)} sensörden geliyor "
            f"(bu sensörlerde %{tr(r_yk)}, tek tek %{tr(yk['anomali_orani'].min()*100)}–%{tr(yk['anomali_orani'].max()*100)}), "
            f"TX-200'ün kalan {len(tx_d)} sensörü %{tr(r_td)} ile diğer modellerle aynı düzeyde ve yüksek grup dışındaki en yüksek sensör %{tr(t2[~yuksek]['anomali_orani'].max()*100)}.")
(A / "grafik_bulgulari.md").write_text(
    "# Grafik bulguları\n\n- " + t1_bulgu + "\n- " + t2_bulgu + "\n", encoding="utf-8")
print(t1_bulgu); print(t2_bulgu); print(mod); print(len(tx), tx["sensor_id"].min(), tx["sensor_id"].max())
