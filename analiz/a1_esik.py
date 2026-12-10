# -*- coding: utf-8 -*-
"""A1 EŞİK ANALİZİ — akış sorusu A1 ("Hangi sensör son 10 dakikada eşiğin dışına çıktı?") için veriye dayalı eşikler.

Kullanım (pandas yeter; Spark/Docker gerekmez):

    python analiz/a1_esik.py                    # veriyi yerelde üretir (yoksa) → analiz → kanit/a1-esik.txt + olcumler.csv
    python analiz/a1_esik.py --olcumsuz         # aynısı, kanit/olcumler.csv'ye satır eklemeden (tekrar çalıştırma)
    python analiz/a1_esik.py --veri <klasör>    # hazır veri: klasör iot/tarih=…/*.jsonl ve boyut/iot/sensorler.csv içerir
    python analiz/a1_esik.py --uret <klasör>    # üretimin yapılacağı klasör (varsayılan: %TEMP%/a1_veri_B221210068)

<klasör>, üreticinin S3'e yazacağı yerleşimin yerel kopyasıdır (ham/ kovasının içeriği). Aynı grubun verisi
Docker'sız şöyle üretildi: araclar/uretici.py içindeki toplu() fonksiyonu, s3() yerine yerel dosyaya yazan sahte bir
istemciyle ve bitiş tarihi 2026-12-09 sabitlenerek çağrıldı (aynı tohum → 3.000.000 satır, 6.116 tekrar; kanit/ ile aynı).
Docker'da veri varsa: ham/ kovasını bir klasöre indirip --veri ile verin.

Ne yapar (is/akis_hatti.py ile aynı pencere: 1 dk, olay_zamani üzerinde, sensör başına, alan maksimumları):
  1. Temizler: sensor_id/olay_zamani boş → at, bütün alanları aynı tekrar → at, ölçüm boşları o alanın hesabına girmez.
  2. (sensör, 1 dk) penceresi başına maks_sicaklik / maks_nem / maks_titresim.
  3. "Gerçek anomali penceresi": içinde T2 tanımıyla (is/toplu_is.py: |x − sensör ortalaması| > 3 × sensör std, 14 günün
     tamamından, örneklem std) anomali olay olan pencere. Alan bazında; ayrıca T2'nin birleşik tanımı (sıcaklık ya da titreşim).
  4. Aday eşikler (pencere maksimumlarının p99…p99,99 kantilleri + yuvarlak sayılar) → gün başına uyarı, kesinlik,
     duyarlılık, bölge payı. 5. Öneri: sensör-gün başına ≤ 1 yanlış uyarı kuralıyla en yüksek duyarlılık; yuvarlanmış.
Çıktı: kanit/a1-esik.txt  (+ kanit/olcumler.csv satırları).
"""
import argparse, glob, os, random, sys, tempfile, time
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd

KOK = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ALANLAR = ["sicaklik", "nem", "titresim"]
ADIM = {"sicaklik": 0.5, "nem": 0.5, "titresim": 0.05}        # öneri için yuvarlama ızgarası
KANTILLER = [0.99, 0.995, 0.999, 0.9995, 0.9999]
YUVARLAK = {"sicaklik": [30, 35, 40, 45, 50, 55, 60], "nem": [60, 65, 70, 75, 80, 85],
            "titresim": [0.4, 0.5, 0.75, 1.0, 1.5, 2.0]}
MAKINE = "Furkan · i7-12700H 20t · 16 GB (Docker 7,6 GB) · Windows 11 Pro"
OLCUMLER = os.path.join(KOK, "kanit", "olcumler.csv")
KOLONLAR = ["zaman", "adim", "bilesen", "olcum", "deger", "birim", "tekrar", "tum_degerler", "makine", "betik", "not"]

ap = argparse.ArgumentParser()
ap.add_argument("--veri", default=None, help="hazır ham veri klasörü (verilmezse --uret klasöründe üretilir)")
ap.add_argument("--uret", default=os.path.join(tempfile.gettempdir(), "a1_veri_B221210068"),
                help="veri yoksa buraya yerelde üretilir (varsayılan: geçici klasör, depoya yazılmaz)")
ap.add_argument("--olcumsuz", action="store_true", help="kanit/olcumler.csv'ye yazma")
ap.add_argument("--max-yanlis", type=float, default=1.0, help="sensör-gün başına izin verilen yanlış uyarı (varsayılan 1)")
a = ap.parse_args()
cikti = []


def veri_uret(hedef):
    """Grup verisini Docker'sız üretir: uretici.toplu() + yerel dosyaya yazan sahte S3; bitiş tarihi 2026-12-09 sabit."""
    import argparse as _ap, datetime as _d, types
    if glob.glob(os.path.join(hedef, "iot", "tarih=*", "*.jsonl")) and os.path.exists(os.path.join(hedef, "boyut", "iot", "sensorler.csv")):
        return
    sys.path.insert(0, os.path.join(KOK, "araclar"))
    import ortak
    class Sahte:
        def get_paginator(self, ad):
            return types.SimpleNamespace(paginate=lambda **k: [])
        def put_object(self, Bucket, Key, Body):
            yol = os.path.join(hedef, *Key.split("/"))
            os.makedirs(os.path.dirname(yol), exist_ok=True)
            with open(yol, "wb") as f:
                f.write(Body)
        def delete_objects(self, **k):
            pass
    ortak.s3 = lambda: Sahte()
    import uretici
    class Tarih(_d.datetime):
        @classmethod
        def now(cls, tz=None):
            return _d.datetime(2026, 12, 9, 19, 0, 0, tzinfo=tz)
    uretici.datetime = Tarih
    grup = uretici.normalle("B221210068")
    r = random.Random(uretici.tohum(grup))
    olay = uretici.uretec("iot", r, grup)
    arg = _ap.Namespace(grup=grup, sablon="iot", toplu=3000000, gun=14, ekle=False, kirli_orani=0.002, tekrar_orani=0.002)
    print(f"veri üretiliyor → {hedef}")
    uretici.toplu(arg, olay, r)


def yaz(s=""):
    print(s)
    cikti.append(s)


# ── 1. Oku + temizle ──────────────────────────────────────────────────────
t0 = time.perf_counter()
VERI = a.veri or a.uret
if not a.veri:
    veri_uret(VERI)
dosyalar = sorted(glob.glob(os.path.join(VERI, "iot", "tarih=*", "*.jsonl")))
ham = pd.concat([pd.read_json(f, lines=True, dtype=False) for f in dosyalar], ignore_index=True)
n_ham = len(ham)
tekilsiz = ham.drop_duplicates()
n_tekrar = n_ham - len(tekilsiz)
olay = tekilsiz.dropna(subset=["sensor_id", "olay_zamani"]).copy()
n_karantina = len(tekilsiz) - len(olay)
olay["olay_zamani"] = pd.to_datetime(olay["olay_zamani"], utc=True)
for c in ALANLAR:
    olay[c] = pd.to_numeric(olay[c], errors="coerce")
boyut = pd.read_csv(os.path.join(VERI, "boyut", "iot", "sensorler.csv"))
bolge_of = boyut.set_index("sensor_id")["bolge"]
olay["bolge"] = olay["sensor_id"].map(bolge_of)
gun_sayisi = len(dosyalar)
yaz("A1 EŞİK ANALİZİ — IoT, grup B221210068 (analiz/a1_esik.py)")
yaz("=" * 78)
yaz("veri: B221210068 · iot · 3.000.000 olay · 14 gün (araclar/uretici.py toplu(), bitiş 2026-12-09)")
yaz(f"ham satır {n_ham:,} · atılan tekrar {n_tekrar:,} · karantina (sensor_id/olay_zamani boş) {n_karantina:,} · "
    f"temiz {len(olay):,} · {gun_sayisi} gün · {olay.sensor_id.nunique()} sensör".replace(",", "."))
yaz("ölçüm boşları: " + " · ".join(f"{c} {int(olay[c].isna().sum())}" for c in ALANLAR) + "  (satır tutuldu; alanın kendi hesabına girmez)")

# ── 2. T2 tanımıyla olay düzeyinde anomali (alan başına) ──────────────────
g = olay.groupby("sensor_id")
for c in ALANLAR:
    m, s = g[c].transform("mean"), g[c].transform("std")          # std = örneklem std (Spark stddev)
    olay[f"an_{c}"] = ((olay[c] - m).abs() > 3 * s)               # T2: mutlak sapma
    olay[f"ust_{c}"] = ((olay[c] - m) > 3 * s)                    # yalnızca üst yönlü (üst eşik bunu yakalayabilir)
olay["an_t2"] = olay["an_sicaklik"] | olay["an_titresim"]        # is/toplu_is.py'deki birleşik tanım
olay["an_hepsi"] = olay["an_t2"] | olay["an_nem"]
olay["pencere"] = olay["olay_zamani"].dt.floor("min")

# ── 3. (sensör, 1 dk) pencere maksimumları ───────────────────────────────
agg = {f"maks_{c}": (c, "max") for c in ALANLAR}
agg.update({f"an_{c}": (f"an_{c}", "max") for c in ALANLAR})
agg.update({f"ust_{c}": (f"ust_{c}", "max") for c in ALANLAR})
agg.update(an_t2=("an_t2", "max"), an_hepsi=("an_hepsi", "max"), n=("sensor_id", "size"))
pen = olay.groupby(["sensor_id", "pencere"]).agg(**agg).reset_index()
pen["bolge"] = pen["sensor_id"].map(bolge_of)
BOLGELER = sorted(pen["bolge"].unique())
n_pen = len(pen)
sensor_gun = pen.sensor_id.nunique() * gun_sayisi
yaz(f"\n(sensör; 1 dk) penceresi: {n_pen:,} (olaylı pencere) · sensör-gün: {sensor_gun:,}".replace(",", "."))
yaz("T2 tanımıyla anomali OLAY / anomali PENCERE sayısı:")
for ad in ALANLAR + ["t2", "hepsi"]:
    yaz(f"  {'an_' + ad:<16} olay {int(olay['an_' + ad].sum()):>7,}   pencere {int(pen['an_' + ad].sum()):>7,}".replace(",", "."))
yaz("  not: sıcaklık/titreşim anomalileri üretici tarafından eklenen gerçek arızalardır; nem için ise 3σ yalnızca normal "
    "dağılımın kuyruğudur (üretici nem'e anomali eklemez) → nem etiketi 'gürültü' etiketidir, kesinliği düşük çıkması beklenir.")
yaz("\nBölge başına olaylı pencere payı (karşılaştırma tabanı): " +
    " · ".join(f"{b} %{100 * (pen.bolge == b).mean():.1f}" for b in BOLGELER))
yaz("Bölge başına ortalama (olay düzeyi): " +
    " · ".join(f"{b} {olay.loc[olay.bolge == b, 'sicaklik'].mean():.1f} °C" for b in BOLGELER))


# ── 4. Aday eşiklerin değerlendirmesi ────────────────────────────────────
def degerlendir(alan, esik, etiket=None, alt=None):
    """Bir eşik için tablo satırı. alt: pencere alt kümesi (bölge)."""
    d = pen if alt is None else alt
    uyari = d[f"maks_{alan}"] > esik
    gercek = d[etiket or f"an_{alan}"]
    n_u = int(uyari.sum())
    tp = int((uyari & gercek).sum())
    fp = n_u - tp
    n_g = int(gercek.sum())
    return dict(esik=esik, uyari=n_u, uyari_gun=n_u / gun_sayisi, tp=tp, fp=fp,
                fp_sensor_gun=fp / (d.sensor_id.nunique() * gun_sayisi),
                kesinlik=tp / n_u if n_u else float("nan"), duyarlilik=tp / n_g if n_g else float("nan"))


def bolge_payi(alan, esik):
    u = pen[pen[f"maks_{alan}"] > esik]
    return u.bolge.value_counts(normalize=True).reindex(BOLGELER).fillna(0)


def en_iyi(alan, alt=None):
    """Izgarada sensör-gün başına ≤ max-yanlis kısıtıyla en yüksek duyarlılık; beraberlikte en yüksek kesinlik."""
    d = pen if alt is None else alt
    mk = d[f"maks_{alan}"].dropna()
    adim = ADIM[alan]
    en = None
    for e in np.arange(np.floor(mk.quantile(.95) / adim) * adim, mk.max() + adim, adim):
        r = degerlendir(alan, round(float(e), 3), alt=alt)
        if r["fp_sensor_gun"] <= a.max_yanlis and r["uyari"] > 0:
            if en is None or (r["duyarlilik"], r["kesinlik"]) > (en["duyarlilik"], en["kesinlik"]):
                en = r
    return en


secilen = {}
for alan in ALANLAR:
    mk = pen[f"maks_{alan}"].dropna()
    adaylar = {f"p{q * 100:g}".replace(".", ","): float(mk.quantile(q)) for q in KANTILLER}
    adaylar.update({f"yuvarlak {v}": float(v) for v in YUVARLAK[alan]})
    yaz(f"\n{'─' * 78}\nALAN: {alan}   (pencere maksimumu: ort {mk.mean():.3f} · medyan {mk.median():.3f} · "
        f"p99 {mk.quantile(.99):.3f} · maks {mk.max():.3f})\n{'─' * 78}")
    yaz("Etiket: T2 anomali penceresi (|x−μ|>3σ, alan başına) — duyarl.üst yalnız üst yönlü anomaliye göre.")
    ust_say = int(pen[f"ust_{alan}"].sum()); toplam_say = int(pen[f"an_{alan}"].sum())
    yaz(f"Gerçek anomali penceresi: {toplam_say} (üst yönlü {ust_say}) · bölge payları ({', '.join(BOLGELER)}): " +
        " ".join(f"%{100 * x:.0f}" for x in pen[pen[f'an_{alan}']].bolge.value_counts(normalize=True).reindex(BOLGELER).fillna(0)))
    yaz(f"{'aday':<14}{'eşik':>8}{'uyarı/gün':>11}{'yanlış/sens-gün':>16}{'kesinlik':>10}{'duyarl.':>9}{'duyarl.üst':>11}   "
        "bölge payı % (" + " ".join(b[:4] for b in BOLGELER) + ")")
    for ad, e in adaylar.items():
        r = degerlendir(alan, e)
        r_ust = degerlendir(alan, e, etiket=f"ust_{alan}")
        pay = bolge_payi(alan, e)
        yaz(f"{ad:<14}{e:>8.3f}{r['uyari_gun']:>11.1f}{r['fp_sensor_gun']:>16.4f}{r['kesinlik']:>10.3f}"
            f"{r['duyarlilik']:>9.3f}{r_ust['duyarlilik']:>11.3f}   " + " ".join(f"{100 * x:>4.0f}" for x in pay))
    en = en_iyi(alan)
    en["duyarlilik_ust"] = degerlendir(alan, en["esik"], etiket=f"ust_{alan}")["duyarlilik"]
    en["pay"] = bolge_payi(alan, en["esik"])
    secilen[alan] = en
    yaz(f"→ ÖNERİ {alan}: eşik {en['esik']:g}  ·  {en['uyari_gun']:.1f} uyarı/gün ({en['uyari_gun'] / 200:.2f} /sensör-gün) · "
        f"kesinlik {en['kesinlik']:.3f} · duyarlılık {en['duyarlilik']:.3f} (üst yönlü {en['duyarlilik_ust']:.3f}) · "
        "bölge payı " + ", ".join(f"{b} %{100 * x:.0f}" for b, x in en["pay"].items()))

# ── 5. Sıcaklık için bölge yanlılığı ve bölge-başı eşik (yan not) ────────
yaz(f"\n{'─' * 78}\nSICAKLIK: BÖLGE YANLILIĞI\n{'─' * 78}")
e_s = secilen["sicaklik"]["esik"]
yaz(f"Genel sıcaklık eşiği {e_s:g} °C — bölge başına uyarı ve bölgenin pencere payı:")
for b in BOLGELER:
    alt = pen[pen.bolge == b]
    r = degerlendir("sicaklik", e_s, alt=alt)
    yaz(f"  {b:<14} uyarı/gün {r['uyari_gun']:>7.1f}  pay %{100 * secilen['sicaklik']['pay'][b]:>3.0f} (pencere payı %{100 * len(alt) / n_pen:.0f})  "
        f"kesinlik {r['kesinlik']:.3f}  duyarlılık {r['duyarlilik']:.3f}  gerçek anomali penceresi {int(alt['an_sicaklik'].sum())}")
pay_max = float(secilen["sicaklik"]["pay"].max())
en_sicak = secilen["sicaklik"]["pay"].idxmax()
yaz(f"En çok uyarı payı: {en_sicak} %{100 * pay_max:.0f} (eşit dağılımda ≈ %{100 / len(BOLGELER):.0f}).")
yaz(f"\nBölge-başı sıcaklık eşiği (aynı kural: sensör-gün başına ≤ {a.max_yanlis:g} yanlış uyarı, en yüksek duyarlılık):")
bolge_esik = {}
for b in BOLGELER:
    en = en_iyi("sicaklik", alt=pen[pen.bolge == b])
    bolge_esik[b] = en
    yaz(f"  {b:<14} eşik {en['esik']:>5g} °C · uyarı/gün {en['uyari_gun']:>6.1f} · kesinlik {en['kesinlik']:.3f} · "
        f"duyarlılık {en['duyarlilik']:.3f}   (bölge ortalaması {olay.loc[olay.bolge == b, 'sicaklik'].mean():.1f} °C)")
tp = sum(bolge_esik[b]["tp"] for b in BOLGELER); up = sum(bolge_esik[b]["uyari"] for b in BOLGELER)
yaz(f"  toplam: uyarı/gün {up / gun_sayisi:.1f} · kesinlik {tp / up:.3f} · duyarlılık {tp / pen['an_sicaklik'].sum():.3f}")

# ── 6. Birleşik uyarı (akis_hatti.py: herhangi bir alan eşiği aşarsa) ─────
yaz(f"\n{'─' * 78}\nBİRLEŞİK UYARI (herhangi bir alan eşiği aşılırsa — akis_hatti.py davranışı)\n{'─' * 78}")
E = {c: secilen[c]["esik"] for c in ALANLAR}


def birlesik(alanlar, etiket):
    u = np.zeros(n_pen, bool)
    for c in alanlar:
        u |= (pen[f"maks_{c}"] > E[c]).to_numpy()
    gercek = pen[etiket].to_numpy()
    tp = int((u & gercek).sum()); n_u = int(u.sum())
    return n_u, tp, tp / n_u if n_u else float("nan"), tp / gercek.sum(), u


for ad, alanlar, et in [("sıcaklık+titreşim (T2 etiketi)", ["sicaklik", "titresim"], "an_t2"),
                        ("yalnız titreşim (T2 etiketi)", ["titresim"], "an_t2"),
                        ("yalnız sıcaklık (T2 etiketi)", ["sicaklik"], "an_t2"),
                        ("üç alan (T2 etiketi)", ALANLAR, "an_t2"),
                        ("üç alan (nem dahil etiket)", ALANLAR, "an_hepsi")]:
    n_u, tp, k, d, u = birlesik(alanlar, et)
    yaz(f"  {ad:<34} uyarı/gün {n_u / gun_sayisi:>7.1f} · yanlış/sensör-gün {(n_u - tp) / sensor_gun:.3f} · "
        f"kesinlik {k:.3f} · duyarlılık {d:.3f}")
u3 = birlesik(ALANLAR, "an_t2")[4]
yaz("  Sensör bazında en çok uyarı (üç alan eşiği): " + ", ".join(
    f"{s} {int(c)}" for s, c in pen[u3].sensor_id.value_counts().head(8).items()))
ariza = pen[u3].sensor_id.str[-3:].astype(int).between(60, 69).mean()
yaz(f"  Uyarıların %{100 * ariza:.0f}'i sensor-060…069 arasında (T2'nin arızalı grubu).")

# ── 7. Öneri ────────────────────────────────────────────────────────────
yaz(f"\n{'=' * 78}\nÖNERİLEN EŞİKLER (kural: sensör-gün başına ≤ {a.max_yanlis:g} yanlış uyarı kısıtıyla en yüksek duyarlılık)\n{'=' * 78}")
for c in ALANLAR:
    s = secilen[c]
    yaz(f"  {c:<9} > {s['esik']:g}   uyarı/gün {s['uyari_gun']:.1f} · kesinlik {s['kesinlik']:.3f} · duyarlılık {s['duyarlilik']:.3f}")
KOMUT = f"--esik-sicaklik {E['sicaklik']:g} --esik-nem {E['nem']:g} --esik-titresim {E['titresim']:g}"
yaz(f"\nKomut satırı (kuralın ürettiği, üç alan): {KOMUT}")
KOMUT2 = f"--esik-sicaklik {E['sicaklik']:g} --esik-titresim {E['titresim']:g}"
yaz(f"Komut satırı (ÖNERİLEN, nem eşiği yok): {KOMUT2}")
yaz(f"""
Yorum:
  • Titreşim: tek başına anomali pencerelerinin tamamını (duyarlılık {secilen['titresim']['duyarlilik']:.3f}) ve yalnızca onları
    (kesinlik {secilen['titresim']['kesinlik']:.3f}) yakalar; bölgeden bağımsız. Asıl uyarı bu eşiktir.
  • Sıcaklık: sensör-gün başına ≤ {a.max_yanlis:g} yanlış uyarı kuralı düşük bir eşik ({E['sicaklik']:g} °C) seçtirir; bu eşik en sıcak
    bölgede (Güneydoğu) uyarıların %{100 * pay_max:.0f}'ini üretir (eşit dağılımda ≈%{100 / len(BOLGELER):.0f}) ve orada kesinlik düşer;
    en soğuk bölgede (Doğu Anadolu) eşik anomaliyi yakalamak için fazla yüksektir (duyarlılık düşer). Tek genel sıcaklık eşiği
    bölgelerarası adil değildir; titreşim aynı pencereleri bölgeden bağımsız yakaladığı için sıcaklık eşiği tamamlayıcıdır.
    Daha yüksek bir eşik (örn. 40 °C: yukarıdaki tabloda) yanlış alarmı azaltır, duyarlılığı düşürür.
  • Nem: etiket gürültüdür ve nem bölge tabanına bağlıdır (nem = 70 − bölge sıcaklığı + …): eşiği aşan pencerelerin %100'ü
    Doğu Anadolu'dan gelir. Kuralın seçtiği eşik ({E['nem']:g}) anlamlı bir arıza uyarısı değildir; nem eşiği verilmemesi önerilir.
  • Bölge-başı sıcaklık eşiği (yukarıdaki yan not): her bölgede duyarlılık ≈1,0 ve kesinlik ≈0,98 — gerçek çözüm budur
    (sensorler.csv ile bölge eşiği ya da sensörün kendi ortalaması + 3σ), ama akis_hatti.py şu an yalnızca genel eşik alır.""")
yaz("""
Notlar / sınırlılıklar:
  • Eşikler yalnızca ÜST sınırdır (akis_hatti.py > karşılaştırır); alt yönlü 3σ sapmaları yakalanmaz (duyarl.üst sütunu).
  • Genel sıcaklık eşiği bölgeler arası taban farkını (≈11–31 °C) görmez: yüksek eşik yalnızca olağan tabanı yüksek
    bölgelerin arızasını yakalar, düşük eşik sıcak bölgede sürekli yanlış alarm üretir. Ayrıntı yukarıdaki bölge tablosunda.
  • Nem etiketi gürültüdür (üretici nem'e anomali eklemez): nem eşiği 'arıza' değil 'uç nem' uyarısıdır, kesinliği düşüktür.
  • Titreşim bölgeden bağımsızdır (|N(0,2; 0,05)|) ve arızada 1,5–4,0'a sıçrar: tek bir genel eşik burada gerçekten uygundur.
  • Eşikler 14 günlük verinin tamamından öğrenildi; canlı akışta aynı dağılım varsayılır.""")
print(f"\n(süre {time.perf_counter() - t0:.0f} s)")

os.makedirs(os.path.join(KOK, "kanit"), exist_ok=True)
with open(os.path.join(KOK, "kanit", "a1-esik.txt"), "w", encoding="utf-8") as f:
    f.write("\n".join(cikti) + "\n")
print("\n→ kanit/a1-esik.txt")

# ── 8. Ölçüm satırları ───────────────────────────────────────────────────
if not a.olcumsuz:
    import csv
    zaman = datetime.now(timezone(timedelta(hours=3))).strftime("%Y-%m-%d %H:%M:%S")
    birim = {"sicaklik": "°C", "nem": "%", "titresim": "g"}
    satir = []
    for c in ALANLAR:
        s = secilen[c]
        satir.append((f"A1 eşik önerisi: {c}", s["esik"], birim[c],
                      f"kesinlik {s['kesinlik']:.3f} · duyarlılık {s['duyarlilik']:.3f} (T2 3σ penceresine göre)"))
        satir.append((f"A1 eşik {c}: uyarı/gün", round(s["uyari_gun"], 1), "uyarı/gün", f"eşik {s['esik']:g}"))
    satir.append(("A1 sıcaklık eşiği: en çok uyarı alan bölgenin payı", round(100 * pay_max, 1), "%", en_sicak))
    yeni = not os.path.exists(OLCUMLER)
    with open(OLCUMLER, "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=KOLONLAR)
        if yeni:
            w.writeheader()
        for ad, deger, bi, nt in satir:
            w.writerow({"zaman": zaman, "adim": "A1", "bilesen": "A1 eşik", "olcum": ad, "deger": deger, "birim": bi,
                        "tekrar": 1, "tum_degerler": "", "makine": MAKINE, "betik": "analiz/a1_esik.py", "not": nt})
    print(f"→ kanit/olcumler.csv (+{len(satir)} satır)")
