# -*- coding: utf-8 -*-
"""ADIM 7 · Z3 bölümleme ve sıcak nokta — anahtar dağılımı ölçümü (TASLAK, henüz çalıştırılmadı).

    docker compose exec spark spark-submit is/a7_bolumleme.py            # ~1-2 dk

Önkoşul: is/a6_duzen.py çalışmış (s3a://islenmis/iot_gunluk/ var).

Ölçülen (14 günün tamamı, tekrarlar dahil):
  1. sensor_id ve bolge için olay sayısı dağılımı: anahtar sayısı, en büyük payı, en büyük/medyan oranı
  2. Anahtara göre N bölüme (N = 3, 6, 12) karma (hash) dağıtım: en yüklü bölümün ortalamaya oranı
     (Kafka konusu için bölüm sayısı adayı; Spark'ın hash(sensor_id) % N dağıtımına benzer)
  3. Zaman kayması: saat başına olay sayısı, en yoğun saatin ortalamaya oranı
Sonuçlar kanit/olcumler.csv'ye (adim=7, bilesen=Z3) ve kanit/a7-bolumleme.txt'ye yazılır.
"""
from pyspark.sql import functions as F
from ortak import oturum, olcum_yaz, kanit_yaz, ISLENMIS

BETIK = "is/a7_bolumleme.py"
KAYNAK = ISLENMIS + "iot_gunluk/"
BOLUM_ADAYLARI = (3, 6, 12)

spark = oturum("a7-bolumleme")
df = spark.read.parquet(KAYNAK)
toplam = df.count()
s = [f"toplam olay: {toplam}"]


def dagilim(ad, kolon):
    """Anahtar başına olay sayısının özeti → (anahtar sayısı, en büyük pay, en büyük/medyan)."""
    sayim = df.groupBy(kolon).count()
    n = sayim.count()
    en = sayim.orderBy(F.desc("count")).first()
    medyan = sayim.approxQuantile("count", [0.5], 0.001)[0]
    pay = en["count"] / toplam
    oran = en["count"] / medyan
    olcum_yaz("7", "Z3", f"{ad}: anahtar sayısı", n, "adet", betik=BETIK)
    olcum_yaz("7", "Z3", f"{ad}: en büyük anahtarın payı", pay * 100, "%", betik=BETIK, not_=f"{en[kolon]}")
    olcum_yaz("7", "Z3", f"{ad}: en büyük / medyan anahtar", oran, "kat", betik=BETIK)
    s.append(f"{ad}: {n} anahtar · en büyük {en[kolon]} = %{pay*100:.2f} · en büyük/medyan {oran:.2f}")
    return sayim


def bolum_yuku(ad, sayim, kolon):
    """Anahtarı N bölüme hash ile dağıt; en yüklü bölümün ortalamaya oranı."""
    for n in BOLUM_ADAYLARI:
        yuk = (sayim.withColumn("bolum", F.pmod(F.hash(kolon), F.lit(n)))
                    .groupBy("bolum").agg(F.sum("count").alias("olay")).collect())
        olaylar = [r["olay"] for r in yuk]
        oran = max(olaylar) / (sum(olaylar) / n)
        olcum_yaz("7", "Z3", f"{ad}: {n} bölümde en yüklü / ortalama", oran, "kat", betik=BETIK,
                  not_=f"bölüm başına olay: {sorted(olaylar)}; {len(olaylar)}/{n} bölüm dolu")
        s.append(f"  {ad} → {n} bölüm: en yüklü/ortalama {oran:.2f} ({len(olaylar)}/{n} bölüm dolu)")


sensor = dagilim("sensor_id", "sensor_id")
bolum_yuku("sensor_id", sensor, "sensor_id")
bolge = dagilim("bolge", "bolge")
bolum_yuku("bolge", bolge, "bolge")

# --- Reyhan ekledi: Kafka'nın gerçek bölümleyicileriyle aynı hesap -------------------------------------------
# Spark'ın hash()'i murmur3; Kafka'da anahtar → bölüm başka işlevle seçilir:
#   - araclar/uretici.py (confluent_kafka / librdkafka, bölümleyici ayarı yok) → varsayılan "consistent_random":
#     crc32(anahtar) % N  (boş anahtar rastgele). Not: üretici boş sensor_id'yi "None" metniyle gönderir.
#   - Java istemcisi / kafka-producer-perf-test → murmur2: (murmur2(anahtar) & 0x7fffffff) % N
import zlib


def murmur2(veri):
    m, h = 0x5bd1e995, (0x9747b28c ^ len(veri)) & 0xffffffff
    n4 = len(veri) // 4
    for i in range(n4):
        k = int.from_bytes(veri[4 * i:4 * i + 4], "little")
        k = (k * m) & 0xffffffff
        k ^= k >> 24
        k = (k * m) & 0xffffffff
        h = ((h * m) & 0xffffffff) ^ k
    kalan = veri[4 * n4:]
    if len(kalan) >= 3: h ^= kalan[2] << 16
    if len(kalan) >= 2: h ^= kalan[1] << 8
    if len(kalan) >= 1:
        h ^= kalan[0]
        h = (h * m) & 0xffffffff
    h ^= h >> 13
    h = (h * m) & 0xffffffff
    h ^= h >> 15
    return h


sayimlar = [(str(r["sensor_id"]).encode("utf-8"), r["count"]) for r in sensor.collect()]
for ad, islev in (("crc32 (librdkafka, uretici.py)", zlib.crc32),
                  ("murmur2 (Java istemcisi)", lambda b: murmur2(b) & 0x7fffffff)):
    for n in BOLUM_ADAYLARI:
        olaylar = [0] * n
        for anah, c in sayimlar:
            olaylar[islev(anah) % n] += c
        oran = max(olaylar) / (sum(olaylar) / n)
        olcum_yaz("7", "Z3", f"sensor_id: Kafka {ad} · {n} bölümde en yüklü / ortalama", oran, "kat", betik=BETIK,
                  not_=f"bölüm başına olay: {sorted(olaylar)}")
        s.append(f"  sensor_id → Kafka {ad} · {n} bölüm: en yüklü/ortalama {oran:.2f}")

saat = (df.withColumn("saat", F.date_trunc("hour", F.to_timestamp("olay_zamani")))
          .groupBy("saat").count())
ort = saat.agg(F.avg("count")).first()[0]
en_saat = saat.orderBy(F.desc("count")).first()
olcum_yaz("7", "Z3", "saat başına en yoğun / ortalama", en_saat["count"] / ort, "kat", betik=BETIK,
          not_=f"en yoğun saat {en_saat['saat']}")
s.append(f"zaman: en yoğun saat {en_saat['saat']} · en yoğun/ortalama {en_saat['count']/ort:.2f}")

print("\n".join(s))
print("→", kanit_yaz("a7-bolumleme.txt", "# is/a7_bolumleme.py · Z3 anahtar dağılımı\n" + "\n".join(s) + "\n"))
spark.stop()
