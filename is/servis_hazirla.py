# -*- coding: utf-8 -*-
"""Adım 9 · Z6 — servis deposuna yüklenecek sonuçları Delta tablosundan hazırlar (Spark tarafı).

    docker compose exec spark spark-submit is/servis_hazirla.py
    docker compose exec araclar python is/servis_yukle.py        ← sonra: MongoDB'ye yükle + gecikme ölç

Girdi : s3a://tablolar/iot (Adım 8 temiz tablo, Adım 10 MERGE sonrası güncel sürüm) + sensorler.csv
Çıktı : s3a://islenmis/servis/sensorler/   200 satır  — sensör kartı: boyut + T2 anomali + son görülme
        s3a://islenmis/servis/sensor_saat/  sensör × saat (UTC) özeti, anomali sayısıyla
        s3a://islenmis/servis/bolge_saat/   T1 (bölge × Türkiye saati), 168 satır
Anomali tanımı T2 ile aynı: sensörün kendi ortalamasından 3σ'dan uzak sıcaklık ya da titreşim.
"""
import time

from pyspark.sql import functions as F, types as T

from ortak import BOYUT, ISLENMIS, TABLOLAR, oturum, olcum_yaz

TABLO = TABLOLAR + "iot"
CIKIS = ISLENMIS + "servis/"
BETIK = "is/servis_hazirla.py"

spark = oturum("servis-hazirla", **{"spark.sql.parquet.outputTimestampType": "TIMESTAMP_MICROS"})
t0 = time.perf_counter()

boyut = spark.read.schema(T.StructType([
    T.StructField("sensor_id", T.StringType()), T.StructField("bolge", T.StringType()),
    T.StructField("model", T.StringType()), T.StructField("kurulum_yili", T.IntegerType())])
).option("header", True).csv(BOYUT)
tablo = spark.read.format("delta").load(TABLO)

istat = (tablo.groupBy("sensor_id")
              .agg(F.avg("sicaklik").alias("m_s"), F.stddev("sicaklik").alias("s_s"),
                   F.avg("titresim").alias("m_t"), F.stddev("titresim").alias("s_t")))
isaretli = (tablo.join(F.broadcast(istat), "sensor_id")      # Adım 8 kararı: 200 satırlık istatistik yayınlanır
                 .withColumn("anomali",
                             (F.abs(F.col("sicaklik") - F.col("m_s")) > 3 * F.col("s_s")) |
                             (F.abs(F.col("titresim") - F.col("m_t")) > 3 * F.col("s_t")))
                 .persist())

# 1) sensör × saat — panodaki "sensörün son 24 saati" grafiği bunu okur
sensor_saat = (isaretli.withColumn("saat", F.date_trunc("hour", "olay_zamani"))
                       .groupBy("sensor_id", "saat")
                       .agg(F.count("*").alias("olay"),
                            F.round(F.avg("sicaklik"), 2).alias("ort_sicaklik"),
                            F.round(F.max("sicaklik"), 2).alias("en_yuksek_sicaklik"),
                            F.round(F.avg("titresim"), 4).alias("ort_titresim"),
                            F.round(F.max("titresim"), 4).alias("en_yuksek_titresim"),
                            F.count(F.when(F.col("anomali"), 1)).alias("anomali")))

# 2) sensör kartı — boyut + T2 + son görülme (A2 "hangi sensör sustu?" sorusunun servis tarafı)
sensorler = (isaretli.groupBy("sensor_id")
                     .agg(F.count("*").alias("olay"),
                          F.count(F.when(F.col("anomali"), 1)).alias("anomali"),
                          F.max("olay_zamani").alias("son_zaman"),
                          F.max_by("sicaklik", "olay_zamani").alias("son_sicaklik"),
                          F.max_by("titresim", "olay_zamani").alias("son_titresim"))
                     .withColumn("anomali_orani", F.round(F.col("anomali") / F.col("olay"), 5))
                     .join(boyut, "sensor_id", "left"))

# 3) T1 — bölge × Türkiye saati (toplu_is.py ile aynı tanım)
bolge_saat = (tablo.join(boyut.select("sensor_id", F.col("bolge").alias("boyut_bolge")), "sensor_id", "left")
                   .withColumn("bolge", F.coalesce("bolge", "boyut_bolge"))
                   .withColumn("saat", F.hour(F.from_utc_timestamp("olay_zamani", "Europe/Istanbul")))
                   .groupBy("bolge", "saat")
                   .agg(F.count("*").alias("olay"),
                        F.round(F.avg("sicaklik"), 2).alias("ort_sicaklik"),
                        F.round(F.avg("titresim"), 4).alias("ort_titresim")))

for ad, df in [("sensorler", sensorler), ("sensor_saat", sensor_saat), ("bolge_saat", bolge_saat)]:
    df.coalesce(1).write.mode("overwrite").parquet(CIKIS + ad)
    n = spark.read.parquet(CIKIS + ad).count()
    print(f"{ad:12s} {n:>7,} satır → {CIKIS}{ad}/")
    olcum_yaz("9", "Z6", f"servis tablosu satır sayısı: {ad}", n, "satır", betik=BETIK, not_=CIKIS + ad)

t = round(time.perf_counter() - t0, 2)
print(f"toplam {t} s")
olcum_yaz("9", "Z6", "servis tablolarını hazırlama süresi (Spark, 3 tablo)", t, "s", betik=BETIK)
spark.stop()
