# -*- coding: utf-8 -*-
"""ADIM 11 · Z8 akış hattı ölçümü — watermark deneyi ve yeniden başlatma deneyi (TASLAK, henüz çalıştırılmadı).

    docker compose exec spark spark-submit is/a11_olc.py --etiket kart-15 --gonderilen <üreticinin yazdığı sayı>
    docker compose exec spark spark-submit is/a11_olc.py --temizle          # deney öncesi tabloları ve checkpoint'leri sil

Akış işini DURDURDUKTAN sonra çalıştırın (aynı anda tek Spark işi).

Yöntem: Kafka konusu (bu koşunun bütün olayları) toplu olarak okunur, bütün alanları aynı olan satırlar teke indirilir,
1 dakikalık pencerelere sayılır → "olması gereken". Delta tablosundaki sayımla pencere pencere karşılaştırılır.
Yalnızca KAPANMIŞ pencereler karşılaştırılır (append modu pencereyi watermark geçince yazar): Delta'daki en son
pencerenin bitişine kadar olanlar. Fark:
  eksik = olması gerekenden az sayılan (geç kalıp atılan ya da kaybolan olay)
  fazla = olması gerekenden çok sayılan (ayıklanamayan tekrar)
Delta tablosunda aynı (pencere, sensör) satırının birden çok kez bulunması da ayrıca sayılır (yeniden başlatma deneyi).
"""
import argparse
from pyspark.sql import functions as F
from ortak import oturum, olcum_yaz, kanit_yaz, HAM_SEMA

BETIK = "is/a11_olc.py"
SEMA = "olay_zamani STRING, sensor_id STRING, bolge STRING, sicaklik DOUBLE, nem DOUBLE, titresim DOUBLE"
VARSAYILAN_TABLOLAR = ["wm12=s3a://islenmis/akis/iot_dogruluk/", "wm30=s3a://islenmis/akis/iot_deney_wm/"]
TEMIZLENECEK = ["s3a://islenmis/akis/iot_dogruluk/", "s3a://islenmis/akis/iot_deney_wm/",
                "s3a://islenmis/_checkpoint/iot_dogruluk/", "s3a://islenmis/_checkpoint/iot_deney_wm/"]

ap = argparse.ArgumentParser()
ap.add_argument("--etiket", help="koşu adı, ör. kart-15, gec-30, yeniden-baslatma")
ap.add_argument("--gonderilen", type=int, default=None, help="üreticinin yazdığı 'gönderilen' olay sayısı")
ap.add_argument("--tablo", action="append", help="ad=yol (birden çok verilebilir); varsayılan: wm12 ve wm30 tabloları")
ap.add_argument("--temizle", action="store_true", help="deney tablolarını ve checkpoint'leri sil, çık")
ap.add_argument("--pencere", default="1 minute")
ap.add_argument("--kosu-basi", default=None,
                help="(Reyhan ekledi) üreticinin başladığı an, UTC ISO (ör. 2026-12-10T01:20:00). Verilirse ayrıca yalnız "
                     "bu andan sonra BAŞLAYAN pencereler karşılaştırılır: koşu öncesine düşen geç olayların pencereleri dışarıda kalır")
a = ap.parse_args()

spark = oturum("a11-olc")


def sil(yol):
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    if fs.exists(p):
        fs.delete(p, True)
        return True
    return False


if a.temizle:
    for y in TEMIZLENECEK:
        print(("silindi  " if sil(y) else "yoktu    ") + y)
    spark.stop()
    raise SystemExit(0)

assert a.etiket, "--etiket gerekli"
tablolar = dict(t.split("=", 1) for t in (a.tablo or VARSAYILAN_TABLOLAR))

# ── Olması gereken: Kafka'daki bütün olaylar, tekrarlar atılmış, kirli kayıt hariç ──────────────
ham = (spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka:29092")
       .option("subscribe", "sensorler").option("startingOffsets", "earliest")
       .option("endingOffsets", "latest").load())
cozulen = (ham.select(F.from_json(F.col("value").cast("string"), SEMA).alias("o")).select("o.*")
              .withColumn("olay_zamani", F.to_timestamp("olay_zamani")))
kafka_ham = cozulen.count()
gecerli = cozulen.where(F.col("sensor_id").isNotNull() & F.col("olay_zamani").isNotNull())
kafka_gecerli = gecerli.count()
tekilsiz = gecerli.dropDuplicates(["olay_zamani", "sensor_id", "bolge", "sicaklik", "nem", "titresim"])
kafka_tekil = tekilsiz.count()
beklenen = (tekilsiz.groupBy(F.window("olay_zamani", a.pencere).alias("w")).count()
            .select(F.col("w.end").alias("bitis"), F.col("count").alias("beklenen")).cache())

s = [f"# is/a11_olc.py · {a.etiket}",
     f"üreticinin 'gönderilen' sayısı : {a.gonderilen if a.gonderilen is not None else '(verilmedi)'}",
     f"Kafka'daki mesaj               : {kafka_ham}",
     f"  kirli (anahtar/zaman boş)    : {kafka_ham - kafka_gecerli}",
     f"  tekrar (bütün alanları aynı) : {kafka_gecerli - kafka_tekil}",
     f"  tekil geçerli olay           : {kafka_tekil}"]
BIL = "Z8"
if a.gonderilen is not None:
    olcum_yaz("11", BIL, f"[{a.etiket}] üreticinin bildirdiği gönderilen", a.gonderilen, "olay", betik=BETIK)
olcum_yaz("11", BIL, f"[{a.etiket}] Kafka'daki mesaj", kafka_ham, "mesaj", betik=BETIK)
olcum_yaz("11", BIL, f"[{a.etiket}] Kafka'da kirli kayıt", kafka_ham - kafka_gecerli, "mesaj", betik=BETIK)
olcum_yaz("11", BIL, f"[{a.etiket}] Kafka'da tekrar", kafka_gecerli - kafka_tekil, "mesaj", betik=BETIK,
          not_="bütün alanları aynı olan satırlar")

# ── Her tablo için karşılaştırma ───────────────────────────────────────────────────────────────
for ad, yol in tablolar.items():
    try:
        d = spark.read.format("delta").load(yol)
        bos = d.limit(1).count() == 0
    except Exception as e:
        s.append(f"\n[{ad}] {yol} okunamadı: {str(e)[:120]}")
        continue
    if bos:      # (Reyhan ekledi) tablo var ama boş: watermark henüz hiçbir pencereyi kapatmadı
        s.append(f"\n[{ad}] {yol}\n  tablo boş — henüz kapanmış pencere yok (watermark koşudan uzun mu?), karşılaştırma yapılmadı")
        olcum_yaz("11", BIL, f"[{a.etiket}/{ad}] kapanmış pencere", 0, "pencere", betik=BETIK, not_="Delta tablosu boş")
        continue
    gozlenen = d.groupBy(F.col("window.end").alias("bitis")).agg(F.sum("olay_sayisi").alias("sayilan"))
    sinir = gozlenen.agg(F.max("bitis")).first()[0]
    kar = (beklenen.where(F.col("bitis") <= F.lit(sinir)).join(gozlenen, "bitis", "left")
           .fillna(0, ["sayilan"]).withColumn("fark", F.col("beklenen") - F.col("sayilan")))
    o = kar.agg(F.sum("beklenen"), F.sum("sayilan"),
                F.sum(F.greatest(F.col("fark"), F.lit(0))), F.sum(F.greatest(-F.col("fark"), F.lit(0))),
                F.count("*")).first()
    bek, say, eksik, fazla, pencere_n = [int(x or 0) for x in o]
    satir = d.count()
    ayrik = d.select("window", "sensor_id").distinct().count()
    gecikme = d.select((F.col("yazim_zamani").cast("double") - F.col("window.end").cast("double")).alias("g")) \
               .agg(F.percentile_approx("g", [0.5, 0.95])).first()[0]
    try:
        surum = spark.sql(f"DESCRIBE HISTORY delta.`{yol}`").count()
    except Exception:
        surum = -1
    pay = 100 * eksik / bek if bek else 0.0
    s += [f"\n[{ad}] {yol}",
          f"  kapanmış pencere (≤ {sinir})  : {pencere_n}",
          f"  olması gereken               : {bek}",
          f"  sayılan                      : {say}",
          f"  eksik (sayıma girmeyen)      : {eksik}  (%{pay:.2f})",
          f"  fazla (ayıklanamayan tekrar) : {fazla}",
          f"  Delta satırı / ayrık anahtar : {satir} / {ayrik}  → aynı pencere iki kez yazılmış: {satir - ayrik}",
          f"  yazım gecikmesi (pencere sonu → yazım): ortanca {gecikme[0]:.0f} s · %95 {gecikme[1]:.0f} s",
          f"  Delta sürüm sayısı           : {surum}"]
    p = f"[{a.etiket}/{ad}]"
    if a.kosu_basi:
        # Koşu öncesine düşen pencereler yalnız geç olaylardan oluşur ve kısa watermark'ta hemen kapanır;
        # payı şişirir (EKIP_NOTLARI 9 Aralık 22.40). Burada yalnız koşu içindeki pencereler:
        ilk_bitis = F.to_timestamp(F.lit(a.kosu_basi)) + F.expr(f"INTERVAL {a.pencere}")
        k2 = kar.where(F.col("bitis") >= ilk_bitis).agg(
            F.sum("beklenen"), F.sum("sayilan"), F.sum(F.greatest(F.col("fark"), F.lit(0))), F.count("*")).first()
        bek2, say2, eksik2, n2 = [int(x or 0) for x in k2]
        pay2 = 100 * eksik2 / bek2 if bek2 else 0.0
        s += [f"  — yalnız koşu içindeki pencereler (başlangıç ≥ {a.kosu_basi} UTC): {n2} pencere",
              f"    olması gereken {bek2} · sayılan {say2} · eksik {eksik2} (%{pay2:.2f})"]
        olcum_yaz("11", BIL, f"{p} koşu içi: olması gereken olay", bek2, "olay", betik=BETIK, not_=f"{n2} pencere, başlangıç ≥ {a.kosu_basi} UTC")
        olcum_yaz("11", BIL, f"{p} koşu içi: sayıma girmeyen olay", eksik2, "olay", betik=BETIK)
        olcum_yaz("11", BIL, f"{p} koşu içi: sayıma girmeyen pay", pay2, "%", betik=BETIK)
    olcum_yaz("11", BIL, f"{p} kapanmış pencerelerde olması gereken olay", bek, "olay", betik=BETIK, not_=f"{pencere_n} pencere")
    olcum_yaz("11", BIL, f"{p} sayılan olay", say, "olay", betik=BETIK)
    olcum_yaz("11", BIL, f"{p} sayıma girmeyen olay", eksik, "olay", betik=BETIK)
    olcum_yaz("11", BIL, f"{p} sayıma girmeyen pay", pay, "%", betik=BETIK)
    olcum_yaz("11", BIL, f"{p} ayıklanamayan tekrar (fazla sayım)", fazla, "olay", betik=BETIK)
    olcum_yaz("11", BIL, f"{p} aynı pencere iki kez yazılmış", satir - ayrik, "satır", betik=BETIK)
    olcum_yaz("11", BIL, f"{p} yazım gecikmesi ortanca", float(gecikme[0]), "s", betik=BETIK)

print("\n".join(s))
print("→", kanit_yaz(f"a11-{a.etiket}.txt", "\n".join(s) + "\n"))
spark.stop()
