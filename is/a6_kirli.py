# -*- coding: utf-8 -*-
"""ADIM 6.5 · Z10 kirli veri kanıtı — eksik alan / boş değer / tekrar / veri kaybı / çarpık anomali ölçümü.

    docker compose exec spark spark-submit is/a6_kirli.py            # hedef < 2 dk

Önkoşul: uretici ile 3 milyon olay, 14 gün ham katmana (s3a://ham/iot/tarih=*/) yazılmış.

Ham metin (spark.read.text) okunur: şema ile okununca "anahtar yok" ile "anahtar var, değer null" birleşir,
oysa üretici (kirlet) ikisini 50/50 üretir. Ölçülen:
  1. alan başına: anahtar EKSİK satır sayısı · anahtar var DEĞER null satır sayısı; ≥1 kusurlu satır; geçersiz zaman damgası
  2. tekrar: (a) bütün alanları aynı fazla kopya (üretici raporu: olcumler.csv'deki 6116) ·
             (b) sensor_id+olay_zamani aynı ama ölçüm değerleri farklı anahtarlar (tekilleştirmenin neden tüm alanlara
                 göre yapıldığının gerekçesi)
  3. sensör başına olay sayısı (14 gün): min/medyan/maks, en düşük 10 sensör ve medyana oranı (sessiz/kayıplı sensör)
  4. anomali yoğunlaşması: anomali = ölçüm, sensörün kendi ortalamasından 3σ'dan uzak (sıcaklık ya da titreşim;
     is/toplu_is.py T2 ile aynı tanım) → en çok anomali üreten 10 sensörün payı
Sonuçlar kanit/olcumler.csv'ye (adim=6, bilesen=Z10) ve kanit/a6-kirli.txt'ye yazılır.
"""
import statistics
from pyspark import StorageLevel
from pyspark.sql import functions as F
from ortak import oturum, olcum_yaz, kanit_yaz, HAM, BOYUT, HAM_SEMA

BETIK = "is/a6_kirli.py"
ALANLAR = ["olay_zamani", "sensor_id", "bolge", "sicaklik", "nem", "titresim"]
ADIM, BILESEN = "6", "Z10"
ISARET_SAYISI = 10

# ANSI kapalı: geçersiz zaman damgası hata fırlatmasın, null dönsün
spark = oturum("a6-kirli", **{"spark.sql.ansi.enabled": "false"})
s = []


def yaz(olcum, deger, birim, not_=""):
    olcum_yaz(ADIM, BILESEN, olcum, deger, birim, betik=BETIK, not_=not_)


# ── 1. ham metin → ayrıştırılmış tablo (bir kez önbelleğe) ───────────────────────────────────────────────
ham = spark.read.text(HAM + "tarih=*/").withColumnRenamed("value", "satir")
cikti = ham.select("satir", F.from_json("satir", HAM_SEMA).alias("j"))
sutunlar = [F.col("satir")] + [F.col("j")[a].alias(a) for a in ALANLAR] + [F.col("j").isNull().alias("bozuk_json")]
df = cikti.select(*sutunlar)

eksik = {a: ~F.col("satir").rlike(r'"%s"\s*:' % a) for a in ALANLAR}
bos = {a: F.col("satir").rlike(r'"%s"\s*:\s*null' % a) for a in ALANLAR}
herhangi_kusur = None
for a in ALANLAR:
    k = eksik[a] | bos[a]
    herhangi_kusur = k if herhangi_kusur is None else (herhangi_kusur | k)
kotu_zaman = F.col("olay_zamani").isNotNull() & F.to_timestamp("olay_zamani").isNull()

df = df.withColumn("kusurlu", herhangi_kusur).withColumn("kotu_zaman", kotu_zaman).persist(StorageLevel.MEMORY_AND_DISK)

# tek geçişte bütün sayaçlar
agg = [F.count("*").alias("toplam"),
       F.sum(F.col("bozuk_json").cast("long")).alias("bozuk_json"),
       F.sum(F.col("kusurlu").cast("long")).alias("kusurlu"),
       F.sum(F.col("kotu_zaman").cast("long")).alias("kotu_zaman")]
for a in ALANLAR:
    agg.append(F.sum(eksik[a].cast("long")).alias(f"eksik_{a}"))
    agg.append(F.sum(bos[a].cast("long")).alias(f"bos_{a}"))
r = df.agg(*agg).first()
toplam = r["toplam"]

yaz("ham satır sayısı", toplam, "adet")
s.append("# is/a6_kirli.py · Z10 kirli veri kanıtı (ham metinden, 14 gün)")
s.append(f"ham satır: {toplam}")
s.append("")
s.append("1) Alan başına kusur: anahtar EKSİK (key yok) ve DEĞER null (key var, değer null)")
s.append(f"   {'alan':<12}{'eksik':>10}{'null':>10}{'toplam':>10}{'eksik payı':>12}")
for a in ALANLAR:
    e, b = r[f"eksik_{a}"] or 0, r[f"bos_{a}"] or 0
    yaz(f"{a}: anahtar eksik satır", e, "adet", "JSON'da anahtar yok")
    yaz(f"{a}: değer null satır", b, "adet", "anahtar var, değer null")
    pay = e / (e + b) * 100 if e + b else 0.0
    s.append(f"   {a:<12}{e:>10}{b:>10}{e + b:>10}{pay:>11.1f}%")
kus = r["kusurlu"] or 0
yaz("en az 1 kusurlu satır", kus, "adet", f"toplamın %{kus / toplam * 100:.3f}'i")
yaz("en az 1 kusurlu satır oranı", kus / toplam * 100, "%")
yaz("geçersiz zaman damgası (anahtar var, ayrıştırılamıyor)", r["kotu_zaman"] or 0, "adet")
yaz("ayrıştırılamayan JSON satırı", r["bozuk_json"] or 0, "adet")
s.append(f"   en az 1 kusurlu satır: {kus} (%{kus / toplam * 100:.3f})")
s.append(f"   geçersiz zaman damgası: {r['kotu_zaman'] or 0} · ayrıştırılamayan JSON satırı: {r['bozuk_json'] or 0}")
s.append("")

# ── 2. tekrarlar ────────────────────────────────────────────────────────────────────────────────────────
tekil = (df.select(*ALANLAR).dropDuplicates().persist(StorageLevel.MEMORY_AND_DISK))
n_tekil = tekil.count()
fazla = toplam - n_tekil
yaz("bütün alanları aynı fazla kopya (toplam − tekil)", fazla, "adet",
    "üretici raporu: 6116 (olcumler.csv, Adım 6 üretici ölçümü); null=null eşit sayıldı")
yaz("bütün alanları aynı fazla kopya oranı", fazla / toplam * 100, "%")
s.append("2) Tekrarlar")
s.append(f"   (a) bütün alanları aynı: toplam {toplam} − tekil {n_tekil} = {fazla} fazla kopya "
         f"(%{fazla / toplam * 100:.3f}); üretici raporu 6116")

cakisma = (tekil.where(F.col("sensor_id").isNotNull() & F.col("olay_zamani").isNotNull())
                .groupBy("sensor_id", "olay_zamani").count().where(F.col("count") > 1))
c = cakisma.agg(F.count("*").alias("anahtar"), F.sum("count").alias("satir")).first()
c_anahtar, c_satir = c["anahtar"] or 0, c["satir"] or 0
yaz("aynı sensor_id+olay_zamani, farklı değerler: anahtar sayısı", c_anahtar, "adet",
    "tekil (tüm alanları farklı) satırlar arasında")
yaz("aynı sensor_id+olay_zamani, farklı değerler: satır sayısı", c_satir, "adet")
s.append(f"   (b) sensor_id+olay_zamani aynı ama değerler farklı: {c_anahtar} anahtar / {c_satir} satır "
         f"→ {'anahtar-bazlı tekilleştirme veri atardı; tüm alanlara göre dropDuplicates doğru' if c_anahtar else 'çakışma yok; tüm alanlara göre dedup yeterli'}")
s.append("")

# ── 3. sensör başına olay sayısı (veri kaybı) ────────────────────────────────────────────────────────────
boyut = {row["sensor_id"]: (row["bolge"], row["model"]) for row in
         spark.read.option("header", True).csv(BOYUT).select("sensor_id", "bolge", "model").collect()}
sayim = {row["sensor_id"]: row["count"] for row in
         tekil.where(F.col("sensor_id").isNotNull()).groupBy("sensor_id").count().collect()}
degerler = sorted(sayim.values())
mn, md, mx = degerler[0], statistics.median(degerler), degerler[-1]
yaz("sensör başına olay: sensör sayısı", len(sayim), "adet", "tekilleştirilmiş, sensor_id dolu")
yaz("sensör başına olay: minimum", mn, "adet")
yaz("sensör başına olay: medyan", md, "adet")
yaz("sensör başına olay: maksimum", mx, "adet")
yaz("sensör başına olay: minimum / medyan", mn / md, "oran")
s.append("3) Sensör başına olay sayısı (tekilleştirilmiş, 14 gün)")
s.append(f"   sensör: {len(sayim)} · min {mn} · medyan {md:.0f} · maks {mx} · min/medyan {mn / md:.3f} · maks/medyan {mx / md:.3f}")
s.append("   en düşük 10 sensör (veri kaybı adayı):")
for i, (sid, n) in enumerate(sorted(sayim.items(), key=lambda x: x[1])[:10], 1):
    bol, model = boyut.get(sid, ("?", "?"))
    yaz(f"en düşük olaylı sensör #{i}: {sid}", n, "adet", f"medyana oranı {n / md:.3f}; model {model}; bölge {bol}")
    s.append(f"     {i:>2}. {sid:<10} {n:>8}  medyana oranı {n / md:.3f}  model {model}  bölge {bol}")
s.append("")

# ── 4. anomali yoğunlaşması (toplu_is.py T2 tanımı) ──────────────────────────────────────────────────────
tablo = tekil.where(F.col("sensor_id").isNotNull() & F.col("olay_zamani").isNotNull())
istat = (tablo.groupBy("sensor_id")
              .agg(F.avg("sicaklik").alias("m_s"), F.stddev("sicaklik").alias("s_s"),
                   F.avg("titresim").alias("m_t"), F.stddev("titresim").alias("s_t")))
isaretli = (tablo.join(istat, "sensor_id")
                 .withColumn("anomali",
                             (F.abs(F.col("sicaklik") - F.col("m_s")) > 3 * F.col("s_s")) |
                             (F.abs(F.col("titresim") - F.col("m_t")) > 3 * F.col("s_t"))))
an = {row["sensor_id"]: (row["olay"], row["anomali"]) for row in
      isaretli.groupBy("sensor_id")
              .agg(F.count("*").alias("olay"), F.count(F.when(F.col("anomali"), 1)).alias("anomali")).collect()}
top_an = sum(v[1] for v in an.values())
top_olay = sum(v[0] for v in an.values())
en_cok = sorted(an.items(), key=lambda x: x[1][1], reverse=True)[:ISARET_SAYISI]
pay = sum(v[1] for _, v in en_cok) / top_an * 100 if top_an else 0.0
beklenen = ISARET_SAYISI / len(an) * 100 if an else 0.0
yaz("anomali satır sayısı (sensör kendi ort. ± 3σ)", top_an, "adet", f"{top_olay} olay içinde; T2 tanımı")
yaz("anomali oranı (genel)", top_an / top_olay * 100 if top_olay else 0.0, "%")
yaz(f"anomalinin en çok anomali üreten {ISARET_SAYISI} sensörde payı", pay, "%",
    f"eşit dağılsaydı %{beklenen:.2f}; sensörler: {','.join(sid for sid, _ in sorted(en_cok))}")
yaz(f"en çok anomali üreten {ISARET_SAYISI} sensörde anomali oranı",
    sum(v[1] for _, v in en_cok) / max(1, sum(v[0] for _, v in en_cok)) * 100, "%")
s.append("4) Anomali yoğunlaşması (çarpık veri) — anomali = sensörün kendi ortalamasından 3σ'dan uzak sıcaklık ya da titreşim")
s.append(f"   anomali: {top_an} / {top_olay} (%{top_an / top_olay * 100 if top_olay else 0:.3f}) · "
         f"en çok anomali üreten {ISARET_SAYISI} sensörün payı: %{pay:.1f} (eşit dağılsaydı %{beklenen:.2f})")
for i, (sid, (n, a_)) in enumerate(en_cok, 1):
    bol, model = boyut.get(sid, ("?", "?"))
    s.append(f"     {i:>2}. {sid:<10} anomali {a_:>6} / {n:>7} (%{a_ / n * 100:.2f})  model {model}  bölge {bol}")
ids = sorted(sid for sid, _ in en_cok)
s.append(f"   sensör kimlikleri (sıralı): {', '.join(ids)}")
s.append(f"   modeller: {sorted(set(boyut.get(sid, ('?', '?'))[1] for sid in ids))}")

print("\n".join(s))
print("→", kanit_yaz("a6-kirli.txt", "\n".join(s) + "\n"))
spark.stop()
