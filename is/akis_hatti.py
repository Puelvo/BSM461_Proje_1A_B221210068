# -*- coding: utf-8 -*-
"""AKIŞ HATTI (IoT şablonu) — iki katman.   TASLAK: henüz çalıştırılıp ölçülmedi.

Kartın çelişkisi: uyarı en geç 30 sn'de çıkmalı, ama olayların %15'i 10 dk'ya kadar geç geliyor
ve hiçbiri kaybolmamalı. Tek sorgu ikisini birden sağlayamaz, bu yüzden iki sorgu:

  A katmanı (uyarı):     kısa watermark + update modu → sonuç pencere dolmadan çıkar.
                         Watermark'tan geç kalan olaylar bu katmanda sayıma girmez (bilerek).
  B katmanı (doğruluk):  uzun watermark + tekrar ayıklama + append modu → Delta tablosu.
                         Geç gelen olaylar burada sayıma girer; sonuç pencere + watermark
                         kadar gecikmeli çıkar.

Çalıştırma (iki ayrı terminal):
  1) docker compose exec araclar python araclar/uretici.py --grup B221210068 --sablon iot --hiz 50
  2) docker compose exec spark spark-submit is/akis_hatti.py --katman ikisi
     (B'yi S3'e yazmak için: ... --katman b --cikti s3)

Bağlantılı haftalar: H3 (idempotentlik) · H10 (Kafka, ofset, teslim) · H11 (pencere, watermark, garanti)
"""
import argparse
from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--katman", default="ikisi", choices=["a", "b", "ikisi"])
ap.add_argument("--cikti", default="konsol", choices=["konsol", "s3"],
                help="yalnız B katmanı için: konsol ya da Delta olarak s3a://islenmis/akis/iot_dogruluk/")
ap.add_argument("--baslangic", default="earliest", choices=["earliest", "latest"],
                help="yalnız ilk başlatmada geçerli; yeniden başlatmada checkpoint'ten devam edilir")
ap.add_argument("--pencere", default="1 minute")
ap.add_argument("--watermark-a", default="30 seconds", help="başlangıç değeri; deneyle doğrulanacak")
ap.add_argument("--watermark-b", default="12 minutes", help="geç verinin üst sınırı (10 dk) + pay; deneyle doğrulanacak")
ap.add_argument("--esik-sicaklik", type=float, default=34.5, help="A1: veriden seçildi (kanit/a1-esik.txt)")
ap.add_argument("--esik-nem", type=float, default=None, help="A1: veride nem anomalisi yok, eşik konmadı")
ap.add_argument("--esik-titresim", type=float, default=0.5, help="A1: veriden seçildi (kanit/a1-esik.txt)")
ap.add_argument("--tum-pencereler", action="store_true", help="eşiği uygulama; veriyi tanımak için bütün pencereleri göster")
ap.add_argument("--deney-watermark", default=None,
                help="watermark deneyi: aynı olaylar bu watermark ile ikinci bir Delta tablosuna da yazılır "
                     "(s3a://islenmis/akis/iot_deney_wm/) — tek işte iki watermark karşılaştırılır")
ap.add_argument("--sayac", action="store_true", help="Kafka'dan okunan ham olay sayısını da yaz (watermark deneyi için)")
ap.add_argument("--ilerleme", action="store_true",
                help="(Reyhan ekledi, tepe yük deneyi) her yığından sonra giriş/işlem hızı ve yığın süresini ILERLEME satırı olarak yaz")
a = ap.parse_args()

KONU = "sensorler"
SEMA = "olay_zamani STRING, sensor_id STRING, bolge STRING, sicaklik DOUBLE, nem DOUBLE, titresim DOUBLE"

spark = SparkSession.builder.appName("akis-iot").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# ── 1. Kafka'dan oku ───────────────────────────────────────────────────────
ham = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:29092")
       .option("subscribe", KONU)
       .option("startingOffsets", a.baslangic)
       .load())

cozulen = (ham.select(F.from_json(F.col("value").cast("string"), SEMA).alias("o"),
                      F.col("timestamp").alias("islem_zamani"))
              .select("o.*", "islem_zamani")
              .withColumn("olay_zamani", F.to_timestamp("olay_zamani")))

# Kirli kayıt (eksik anahtar ya da zaman): pencerelenemez. TODO (Z10): bunları atmak yerine ayrı sayın.
olaylar = cozulen.where(F.col("sensor_id").isNotNull() & F.col("olay_zamani").isNotNull())

sorgular = []

# ── 2. A katmanı: uyarı ────────────────────────────────────────────────────
if a.katman in ("a", "ikisi"):
    a_pencere = (olaylar
                 .withWatermark("olay_zamani", a.watermark_a)
                 .groupBy(F.window("olay_zamani", a.pencere), "sensor_id")
                 .agg(F.count("*").alias("olay_sayisi"),
                      F.max("sicaklik").alias("maks_sicaklik"),
                      F.max("nem").alias("maks_nem"),
                      F.max("titresim").alias("maks_titresim")))
    kosullar = []
    if a.esik_sicaklik is not None:
        kosullar.append(F.col("maks_sicaklik") > a.esik_sicaklik)
    if a.esik_nem is not None:
        kosullar.append(F.col("maks_nem") > a.esik_nem)
    if a.esik_titresim is not None:
        kosullar.append(F.col("maks_titresim") > a.esik_titresim)
    if kosullar and not a.tum_pencereler:          # --tum-pencereler: eşiksiz, bütün pencereler (veriyi tanımak için)
        anomali = kosullar[0]
        for k in kosullar[1:]:
            anomali = anomali | k
        a_pencere = a_pencere.where(anomali)
    # yazim_zamani - window.end = uyarının gecikmesi (30 sn sınırını göstermek için)
    a_pencere = a_pencere.withColumn("yazim_zamani", F.current_timestamp())
    sorgular.append(
        a_pencere.writeStream.queryName("a_uyari").outputMode("update").format("console")
        .option("truncate", False).option("numRows", 20)
        .trigger(processingTime="10 seconds").start())

    # Hangi sensör sustu? Sensör başına son görülme anı; "sustu" kararı okuma anında verilir (now - son_gorulme).
    a_sagligi = (olaylar.groupBy("sensor_id")
                 .agg(F.max("olay_zamani").alias("son_gorulme"), F.count("*").alias("olay_sayisi")))
    sorgular.append(
        a_sagligi.writeStream.queryName("a_sensor_sagligi").outputMode("update").format("console")
        .option("truncate", False).option("numRows", 20)
        .trigger(processingTime="10 seconds").start())

# ── 3. B katmanı: doğruluk ─────────────────────────────────────────────────
def b_pencere_kur(watermark):
    """Tekrar ayıkla → pencereli sayım. IoT olayında kimlik alanı yok; tekrar = bütün alanları aynı olan satır.
    (sensor_id + olay_zamani tek başına yetmez: aynı sensör aynı anda birden çok gerçek ölçüm üretebilir.)"""
    return (olaylar
            .withWatermark("olay_zamani", watermark)
            .dropDuplicates(["olay_zamani", "sensor_id", "bolge", "sicaklik", "nem", "titresim"])
            .groupBy(F.window("olay_zamani", a.pencere), "sensor_id")
            .agg(F.count("*").alias("olay_sayisi"),
                 F.avg("sicaklik").alias("ort_sicaklik"),
                 F.avg("nem").alias("ort_nem"),
                 F.avg("titresim").alias("ort_titresim"),
                 F.max("titresim").alias("maks_titresim"))
            .withColumn("yazim_zamani", F.current_timestamp()))


if a.katman in ("b", "ikisi"):
    b_pencere = b_pencere_kur(a.watermark_b)
    if a.cikti == "konsol":
        sorgular.append(
            b_pencere.writeStream.queryName("b_dogruluk").outputMode("append").format("console")
            .option("truncate", False).option("numRows", 20)
            .trigger(processingTime="30 seconds").start())
    else:
        # Delta: her yığın tek commit; yarıda kesilirse tablo eski sürümde kalır. Checkpoint: kalınan offset.
        sorgular.append(
            b_pencere.writeStream.queryName("b_dogruluk").outputMode("append").format("delta")
            .option("path", "s3a://islenmis/akis/iot_dogruluk/")
            .option("checkpointLocation", "s3a://islenmis/_checkpoint/iot_dogruluk/")
            .trigger(processingTime="30 seconds").start())

if a.deney_watermark:
    # Watermark deneyi (Adım 11.4): aynı Kafka konusu, başka watermark, ayrı tablo. Ölçüm: is/a11_olc.py
    sorgular.append(
        b_pencere_kur(a.deney_watermark).writeStream.queryName("b_deney_wm").outputMode("append").format("delta")
        .option("path", "s3a://islenmis/akis/iot_deney_wm/")
        .option("checkpointLocation", "s3a://islenmis/_checkpoint/iot_deney_wm/")
        .trigger(processingTime="30 seconds").start())

# ── 4. İsteğe bağlı sayaç: watermark deneyinde "gönderilen / okunan / sayıma giren" karşılaştırması ──
if a.sayac:
    sayac = cozulen.groupBy().agg(F.count("*").alias("kafkadan_okunan"),
                                  F.count("olay_zamani").alias("zamani_gecerli"))
    sorgular.append(
        sayac.writeStream.queryName("sayac").outputMode("update").format("console")
        .trigger(processingTime="10 seconds").start())

if a.ilerleme:
    # Spark UI'daki "Input Rate / Process Rate / Batch Duration" ile aynı değerler (StreamingQuery.lastProgress)
    import json, threading, time

    def ilerleme_yaz():
        son = {}
        while True:
            time.sleep(3)
            for q in spark.streams.active:
                p = q.lastProgress
                if p and son.get(q.name) != p["batchId"]:
                    son[q.name] = p["batchId"]
                    print("ILERLEME " + json.dumps({
                        "sorgu": q.name, "yigin": p["batchId"], "zaman": p["timestamp"], "satir": p["numInputRows"],
                        "giris_hizi": p.get("inputRowsPerSecond"), "islem_hizi": p.get("processedRowsPerSecond"),
                        "sure_ms": p["durationMs"].get("triggerExecution")}), flush=True)

    threading.Thread(target=ilerleme_yaz, daemon=True).start()

spark.streams.awaitAnyTermination()
