# -*- coding: utf-8 -*-
"""TOPLU HAT — IoT (grup B221210068). Ham JSON (S3) → temizleme → Delta tablosu → iki toplu soru.

    docker compose exec spark spark-submit is/toplu_is.py --sablon iot                 # ~1,5 dk
    docker compose exec spark spark-submit is/toplu_is.py --sablon iot --bekle 300     # + Spark UI açık kalsın

Önkoşul: docker compose exec araclar python araclar/uretici.py --grup B221210068 --sablon iot --toplu 3000000 --gun 14

İki toplu soru (Adım 3):
  T1  Bölge bazında, günün saatine göre (Türkiye saati) ortalama sıcaklık ve titreşim deseni nasıl?
  T2  Hangi sensörler en sık anomali üretiyor; anomali sıklığı model ve kurulum yılına göre değişiyor mu?
      Anomali = ölçüm, o sensörün kendi 14 günlük ortalamasından 3 standart sapmadan fazla uzakta
      (sıcaklık ya da titreşim). Sensöre göre tanımlıyoruz çünkü bölgelerin olağan sıcaklığı farklı.

Kirli veri kararları (Z10) — sayılar kanit/olcumler.csv'ye yazılır:
  • bütün alanları aynı tekrar        → atılır (dropDuplicates; IoT olayında olay kimliği yok)
  • sensor_id ya da olay_zamani boş   → karantina tablosuna ayrılır (s3a://islenmis/iot_karantina/);
                                        sensörü/zamanı bilinmeyen ölçüm ne sensöre ne pencereye yazılabilir
  • bolge boş                         → sensorler.csv'deki bölgeyle doldurulur (T1'de join ile)
  • sicaklik / nem / titresim boş     → satır kalır; o ölçüm yalnızca kendi hesabına girmez (avg null'ı yok sayar)

Çıktılar:
  s3a://tablolar/iot                      temiz olaylar · Delta · tarih=…/ · gün başına 1 dosya · zstd (Adım 6 kararı)
  s3a://islenmis/iot_karantina/           ayrılan kirli kayıtlar
  s3a://islenmis/sonuc/t1_bolge_saat/     T1 sonucu      + analiz/sonuc_t1_bolge_saat.csv (grafik için)
  s3a://islenmis/sonuc/t2_sensor_anomali/ T2 sonucu      + analiz/sonuc_t2_sensor_anomali.csv
  kanit/explain-1.txt (T1 planı) · kanit/explain-2.txt (T2 planı)
"""
import argparse, os, sys, time
from pyspark.sql import functions as F, types as T

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from ortak import oturum, olcum_yaz, kanit_yaz, KOK, HAM, HAM_SEMA, BOYUT, ISLENMIS, TABLOLAR

ap = argparse.ArgumentParser()
ap.add_argument("--sablon", required=True, choices=["iot"], help="bu grup yalnızca iot şablonunu kullanır")
ap.add_argument("--bekle", type=int, default=0, help="iş bitince Spark UI için kaç saniye açık kalsın")
ap.add_argument("--olcumsuz", action="store_true", help="sayıları olcumler.csv'ye yazma (tekrar çalıştırmalarda)")
a = ap.parse_args()

BETIK = "is/toplu_is.py"
TABLO = TABLOLAR + "iot"
KARANTINA = ISLENMIS + "iot_karantina/"
SONUC = ISLENMIS + "sonuc/"
OLCUMLER = ["sicaklik", "nem", "titresim"]

spark = oturum("toplu-iot", **{"spark.sql.parquet.compression.codec": "zstd"})   # Adım 6: zstd


def yaz(*args, **kw):
    if not a.olcumsuz:
        olcum_yaz(*args, betik=BETIK, **kw)


def sure(t0):
    return time.perf_counter() - t0


# ── 1. Ham veriyi oku (şema elle — Adım 6: çıkarım bütün JSON'u bir kez fazladan okur) ─────
t0 = time.perf_counter()
ham = (spark.read.schema(HAM_SEMA).json(HAM)
       .withColumn("olay_zamani", F.to_timestamp("olay_zamani")))
n_ham = ham.count()
print(f"ham satır: {n_ham:,}   ({sure(t0):.1f} s)")

# ── 2. Temizle ─────────────────────────────────────────────────────────────
t0 = time.perf_counter()
tekilsiz = ham.dropDuplicates().persist()             # bütün sütunlar aynıysa tekrar; 4 kez kullanılıyor → önbellek
n_tekilsiz = tekilsiz.count()
karantina = tekilsiz.where(F.col("sensor_id").isNull() | F.col("olay_zamani").isNull())
temiz = (tekilsiz.where(F.col("sensor_id").isNotNull() & F.col("olay_zamani").isNotNull())
                 .withColumn("tarih", F.to_date("olay_zamani")))

sayim = temiz.agg(F.count("*").alias("n"),
                  F.count(F.when(F.col("bolge").isNull(), 1)).alias("bolge_bos"),
                  *[F.count(F.when(F.col(c).isNull(), 1)).alias(f"{c}_bos") for c in OLCUMLER]).first()
n_karantina = karantina.count()
print(f"tekrar atıldı: {n_ham - n_tekilsiz:,} · karantinaya: {n_karantina:,} · temiz: {sayim['n']:,} "
      f"(bölgesi boş {sayim['bolge_bos']:,} → sensorler.csv'den doldurulacak)   ({sure(t0):.1f} s)")
yaz("8", "Z10", "toplu iş: atılan tekrar (bütün alanlar aynı)", n_ham - n_tekilsiz, "olay", not_="dropDuplicates()")
yaz("8", "Z10", "toplu iş: karantinaya ayrılan (sensor_id ya da olay_zamani boş)", n_karantina, "olay", not_=KARANTINA)
yaz("8", "Z10", "toplu iş: bölgesi boş, sensorler.csv'den doldurulan", sayim["bolge_bos"], "olay", not_="T1'de coalesce(bolge, boyut.bolge)")
for c in OLCUMLER:
    yaz("8", "Z10", f"toplu iş: {c} boş, satır tutuldu", sayim[f"{c}_bos"], "olay", not_=f"{c} yalnızca kendi hesabına girmez")
yaz("8", "Z5", "toplu iş: temiz olay sayısı", sayim["n"], "olay")

# ── 3. Yaz: Delta tablosu (tarih=…/, gün başına 1 dosya — Adım 6 kararı) + karantina ─────────
t0 = time.perf_counter()
(temiz.repartition("tarih").write.format("delta").mode("overwrite")
      .option("overwriteSchema", "true").partitionBy("tarih").save(TABLO))
karantina.coalesce(1).write.mode("overwrite").parquet(KARANTINA)
t_yaz = sure(t0)
print(f"Delta yazıldı: {TABLO}   ({t_yaz:.1f} s)")
yaz("8", "Z5", "toplu iş: temizle + Delta'ya yaz süresi", t_yaz, "s", not_="dropDuplicates + repartition(tarih) + Delta (zstd)")

# ── 4. Boyut tablosu ───────────────────────────────────────────────────────
boyut = spark.read.schema(T.StructType([
    T.StructField("sensor_id", T.StringType()), T.StructField("bolge", T.StringType()),
    T.StructField("model", T.StringType()), T.StructField("kurulum_yili", T.IntegerType())])
).option("header", True).csv(BOYUT)

tablo = spark.read.format("delta").load(TABLO)

# ── 5. T1: bölge × günün saati ─────────────────────────────────────────────
# Boyut tablosu küçük (200 satır), olay tablosu büyük: Spark burada broadcast hash join seçer (explain'e bakın).
t1 = (tablo.join(boyut.select("sensor_id", F.col("bolge").alias("boyut_bolge")), "sensor_id", "left")
           .withColumn("bolge", F.coalesce("bolge", "boyut_bolge"))
           .withColumn("saat", F.hour(F.from_utc_timestamp("olay_zamani", "Europe/Istanbul")))
           .groupBy("bolge", "saat")
           .agg(F.count("*").alias("olay"),
                F.round(F.avg("sicaklik"), 2).alias("ort_sicaklik"),
                F.round(F.avg("titresim"), 4).alias("ort_titresim"))
           .orderBy("bolge", "saat"))

# ── 6. T2: sensör başına anomali sıklığı ───────────────────────────────────
istat = (tablo.groupBy("sensor_id")
              .agg(F.avg("sicaklik").alias("m_s"), F.stddev("sicaklik").alias("s_s"),
                   F.avg("titresim").alias("m_t"), F.stddev("titresim").alias("s_t")))
isaretli = (tablo.join(istat, "sensor_id")
                 .withColumn("anomali",
                             (F.abs(F.col("sicaklik") - F.col("m_s")) > 3 * F.col("s_s")) |
                             (F.abs(F.col("titresim") - F.col("m_t")) > 3 * F.col("s_t"))))
t2 = (isaretli.groupBy("sensor_id")
              .agg(F.count("*").alias("olay"),
                   F.count(F.when(F.col("anomali"), 1)).alias("anomali"))
              .withColumn("anomali_orani", F.round(F.col("anomali") / F.col("olay"), 5))
              .join(boyut.select("sensor_id", "bolge", "model", "kurulum_yili"), "sensor_id", "left")
              .orderBy(F.desc("anomali_orani")))


def plan(df):
    return df._jdf.queryExecution().explainString(
        spark._jvm.org.apache.spark.sql.execution.ExplainMode.fromString("formatted"))


for ad, df, dosya, soru in [("T1", t1, "explain-1.txt", "bölge × günün saati: ortalama sıcaklık ve titreşim"),
                            ("T2", t2, "explain-2.txt", "sensör başına anomali sıklığı (3σ) + model, kurulum yılı")]:
    baslik = (f"# {ad} — {soru}\n# is/toplu_is.py · Delta tablosu {TABLO} · spark.sql.shuffle.partitions=8 · "
              f"autoBroadcastJoinThreshold=10MB (varsayılan)\n# Plan aşağıdan yukarı okunur. Yorum: kanit/explain-yorum.md\n\n")
    kanit_yaz(dosya, baslik + plan(df))
    t0 = time.perf_counter()
    sonuc = df.collect()
    t_s = sure(t0)
    print(f"{ad}: {len(sonuc)} satır   ({t_s:.2f} s)   → kanit/{dosya}")
    yaz("8", "Z5", f"{ad} sorgu süresi (ilk çalıştırma)", t_s, "s", not_=soru)
    yol = SONUC + ("t1_bolge_saat/" if ad == "T1" else "t2_sensor_anomali/")
    spark.createDataFrame(sonuc, df.schema).coalesce(1).write.mode("overwrite").parquet(yol)
    csv = os.path.join(KOK, "analiz", "sonuc_t1_bolge_saat.csv" if ad == "T1" else "sonuc_t2_sensor_anomali.csv")
    with open(csv, "w", encoding="utf-8") as f:
        f.write(",".join(df.columns) + "\n")
        for r in sonuc:
            f.write(",".join("" if v is None else str(v) for v in r) + "\n")

# Kısa özet: ekrana
print("\nT1 ilk satırlar:")
t1.show(6, truncate=False)
print("T2 en sık anomali üreten sensörler:")
t2.show(8, truncate=False)

if a.bekle:
    print(f"Spark UI açık: http://localhost:4040   ({a.bekle} s bekleniyor)")
    time.sleep(a.bekle)
spark.stop()
