# -*- coding: utf-8 -*-
"""Rapor 4 (Z1, 100× önerisi) · "uçta ön toplama hacmi kaç kat düşürür?" — 1 dk pencere sayımıyla ölçüm.

    docker compose exec spark spark-submit is/a4_on_toplama.py            # ~1 dk

Girdi: s3a://tablolar/iot (Delta, temiz olaylar; is/toplu_is.py yazar).
Ön toplama = sensör ağ geçidinin her sensör için dakikada bir özet satırı göndermesi:
  (sensor_id, dakika) → olay sayısı, sıcaklık/nem/titreşim için ortalama, en küçük, en büyük.
Ölçülen (aynı veri, aynı biçim: Parquet zstd, gün başına 1 dosya):
  satır sayısı ham ↔ özet, S3'teki bayt ham ↔ özet, sensör×dakika başına ortalama olay (veri yoğunluğu).
Düşüş oranı veri yoğunluğuna bağlıdır: oran ≈ sensör başına dakikadaki olay sayısı. Kart hızındaki oran bu yüzden
ölçülemez, yoğunluktan hesaplanır (kanıtta "hesap" diye ayrı yazılır).
"""
from pyspark.sql import functions as F
from ortak import oturum, olcum_yaz, s3_boyut, mb, kanit_yaz, ISLENMIS, TABLOLAR

BETIK = "is/a4_on_toplama.py"
HAM_YOL = ISLENMIS + "on_toplama/ham/"
OZET_YOL = ISLENMIS + "on_toplama/ozet_1dk/"
OLCU = ["sicaklik", "nem", "titresim"]

spark = oturum("a4-on-toplama")
ham = (spark.read.format("delta").load(TABLOLAR + "iot")
       .select("olay_zamani", "sensor_id", "bolge", *OLCU)
       .withColumn("tarih", F.to_date("olay_zamani")))

ozet = (ham.groupBy("sensor_id", "bolge", F.date_trunc("minute", "olay_zamani").alias("dakika"))
        .agg(F.count(F.lit(1)).alias("olay"),
             *[f(c).alias(f"{c}_{ad}") for c in OLCU for f, ad in ((F.avg, "ort"), (F.min, "min"), (F.max, "max"))])
        .withColumn("tarih", F.to_date("dakika")))

# İkisini de aynı biçim ve düzende yaz: Parquet zstd, gün başına 1 dosya (Adım 6 kararı)
for df, yol in ((ham, HAM_YOL), (ozet, OZET_YOL)):
    (df.repartition("tarih").write.mode("overwrite").option("compression", "zstd")
       .partitionBy("tarih").parquet(yol))

n_ham = spark.read.parquet(HAM_YOL).count()
oz = spark.read.parquet(OZET_YOL)
n_ozet = oz.count()
_, b_ham = s3_boyut(spark, HAM_YOL)
_, b_ozet = s3_boyut(spark, OZET_YOL)
dagilim = oz.agg(F.expr("percentile_approx(olay, 0.5)").alias("ort"), F.max("olay").alias("enc")).first()
sensor = oz.select("sensor_id").distinct().count()
dakika = oz.select("dakika").distinct().count()

oran_satir = n_ham / n_ozet
oran_bayt = b_ham / b_ozet
yogunluk = n_ham / (sensor * dakika)            # bütün sensör×dakika hücrelerine düşen ortalama olay

olcum_yaz("4", "Z1", "ön toplama 1 dk: ham satır", n_ham, "satır", betik=BETIK, not_="tablolar/iot temiz olaylar")
olcum_yaz("4", "Z1", "ön toplama 1 dk: özet satır", n_ozet, "satır", betik=BETIK, not_="(sensor_id, dakika) başına 1 satır")
olcum_yaz("4", "Z1", "ön toplama 1 dk: satır düşüş oranı", round(oran_satir, 2), "kat", betik=BETIK)
olcum_yaz("4", "Z1", "ön toplama 1 dk: ham Parquet zstd boyutu", round(mb(b_ham), 2), "MiB", betik=BETIK)
olcum_yaz("4", "Z1", "ön toplama 1 dk: özet Parquet zstd boyutu", round(mb(b_ozet), 2), "MiB", betik=BETIK)
olcum_yaz("4", "Z1", "ön toplama 1 dk: bayt düşüş oranı", round(oran_bayt, 2), "kat", betik=BETIK)
olcum_yaz("4", "Z1", "veri yoğunluğu: sensör×dakika başına olay", round(yogunluk, 3), "olay", betik=BETIK,
          not_=f"{sensor} sensör × {dakika} dakika")

def tr(x):
    """Türkçe binlik ayırıcı (rapor_kontrol.py 1.234 biçimini okur)."""
    return f"{x:,.0f}".replace(",", ".")

# Hesap: kart hızında yoğunluk = 60.000 olay/s × 60 s ÷ sensör sayısı (kart sensör sayısını vermez)
def kart(sensor_sayisi, hiz=60_000):
    return hiz * 60 / sensor_sayisi

s = [
    "ÖN TOPLAMA — 1 dakikalık pencere (sensör ağ geçidinde dakikalık özet), ölçüm",
    f"betik: {BETIK} · girdi: s3a://tablolar/iot (Delta) · çıktı: {HAM_YOL}, {OZET_YOL} (ikisi de Parquet zstd, gün başına 1 dosya)",
    "",
    f"ham olay satırı           : {tr(n_ham)}",
    f"özet satırı (sensör×dk)   : {tr(n_ozet)}   (özet sütunları: olay sayısı + {len(OLCU)} ölçü × ort/min/max)",
    f"satır düşüş oranı         : {oran_satir:.2f} kat",
    f"ham Parquet zstd          : {mb(b_ham):.2f} MiB",
    f"özet Parquet zstd         : {mb(b_ozet):.2f} MiB",
    f"bayt düşüş oranı          : {oran_bayt:.2f} kat",
    f"veri yoğunluğu            : {sensor} sensör × {tr(dakika)} dakika → hücre başına {yogunluk:.3f} olay;",
    f"                            dolu hücrede ortanca {dagilim['ort']} olay, en çok {dagilim['enc']}",
    "",
    "Yorum: düşüş oranı, sensör başına dakikada düşen olay sayısıyla sınırlı. Kitin toplu verisi 200 sensöre 14 günde",
    "3 milyon olay, yani sensör başına dakikada 1'den az olay: özet satırı neredeyse ham satır kadar, üstelik daha geniş.",
    "Bu veride ön toplama hacmi düşürmüyor; kazanç ancak yoğun akışta çıkar.",
    "",
    "HESAP (ölçülmedi): kart hızında (60.000 olay/s) sensör başına dakikada düşen olay = 3.600.000 ÷ sensör sayısı.",
    "Kart sensör sayısını vermiyor; satır düşüşü üst sınırı bu yoğunluktur:",
]
for n in (200, 10_000, 100_000):
    s.append(f"  {tr(n):>7} sensör → sensör başına {tr(kart(n)):>9} olay/dk → satır en çok ≈ {tr(kart(n))} kat azalır")
s += [
    "  (bayt oranı satır oranından küçük olur: özet satırı ham satırdan geniş — burada ölçülen genişlik farkı",
    f"   {(b_ozet / n_ozet) / (b_ham / n_ham):.2f} kat, sıkıştırılmış Parquet'te satır başına bayt)",
    "",
    "Bedel: tek tek olaylar kaybolur. T2'nin anomali tanımı (olay başına 3σ) özetten tam hesaplanamaz; min/max yalnız",
    "o dakikada en az bir anomali olup olmadığını gösterir, kaç olay olduğunu göstermez. KVKK ve hata ayıklama için ham",
    "verinin bir kopyası (en azından kısa süre) yine saklanmalıdır.",
]
yol = kanit_yaz("a4-on-toplama.txt", "\n".join(s) + "\n")
print("\n".join(s))
print("→", yol)
spark.stop()
