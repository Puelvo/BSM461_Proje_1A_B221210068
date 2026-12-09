# -*- coding: utf-8 -*-
"""ADIM 6 · Z2 dosya biçimi — JSON ↔ Parquet, üç sıkıştırma kodeki.

    docker compose exec spark spark-submit is/a6_bicim.py            # ~3-5 dk

Önkoşul: toplu veri üretilmiş olmalı
    docker compose exec araclar python araclar/uretici.py --grup B221210068 --sablon iot --toplu 3000000 --gun 14

Ölçülenler (hepsi kanit/olcumler.csv'ye ve kanit/a6-bicim.txt'ye yazılır):
  1) Şema çıkarımı ↔ elle verilen şema: süre
  2) Aynı veri Parquet olarak üç kodekle (snappy · zstd · gzip): dosya sayısı, toplam boyut, yazma süresi
  3) Aynı sorgu JSON'da ve her Parquet kodekinde — 3'er kez, ortanca süre
     Sorgu: "sensör başına ortalama sıcaklık" (6 sütundan 2'sini okur → Parquet sütun seçimi/projection farkı)

Yöntem: ölçümden önce bir ısınma turu atılır (JVM, S3 bağlantıları). Yazma ve sorgu tekrarları kodekler arasında
dönüşümlü yapılır (snappy, zstd, gzip, snappy, …) — ilk denemede ilk sıradaki kodek ısınmanın bedelini ödedi
(kanit/a6-bicim-ilk-deneme.txt), sıra etkisi böylece her kodeke eşit dağılır.
Henüz temizleme yok; yalnızca biçim değişiyor. Parquet'e yazarken olay_zamani metinden timestamp'e çevrilir
(tipli sütun — biçim kararının bir parçası).
"""
from pyspark.sql import functions as F
from ortak import (oturum, olc, olcum_yaz, s3_boyut, mb, kanit_yaz,
                   HAM, HAM_SEMA, ISLENMIS)

BETIK = "is/a6_bicim.py"
TEKRAR = 3
KODEKLER = ["snappy", "zstd", "gzip"]
HEDEF = ISLENMIS + "iot_bicim/"

spark = oturum("a6-bicim")
s = []

# ── 1) Şema çıkarımı ↔ elle şema ───────────────────────────────────────────
spark.read.schema(HAM_SEMA).json(HAM).count()          # ısınma — ölçülmez
_, t_cikar, _ = olc(lambda: spark.read.json(HAM).schema)
_, t_elle, _ = olc(lambda: spark.read.schema(HAM_SEMA).json(HAM).schema)
olcum_yaz("6", "Z2", "JSON şema çıkarımı süresi", t_cikar, "s", betik=BETIK, not_="spark.read.json(HAM).schema — bütün JSON bir kez okunur")
olcum_yaz("6", "Z2", "JSON elle şema süresi", t_elle, "s", betik=BETIK, not_="spark.read.schema(HAM_SEMA).json(HAM).schema — veri okunmaz")
s.append(f"şema çıkarımı: {t_cikar:.1f} s   ↔   şema elle: {t_elle:.2f} s")

# ── 2) Biçim ve kodek: boyut, dosya sayısı, yazma süresi ───────────────────
ham = spark.read.schema(HAM_SEMA).json(HAM)
satir = ham.count()
olcum_yaz("6", "Z2", "ham olay sayısı (JSON satırı)", satir, "satır", betik=BETIK, not_="tekrarlar dahil")

n_json, b_json = s3_boyut(spark, HAM)
olcum_yaz("6", "Z2", "JSON toplam boyut", mb(b_json), "MiB", betik=BETIK, not_=f"{n_json} dosya · s3://ham/iot/")
olcum_yaz("6", "Z2", "JSON olay başına bayt", b_json / satir, "bayt/olay", betik=BETIK, not_="Z1 hacim hesabı için (Furkan)")

tipli = ham.withColumn("olay_zamani", F.to_timestamp("olay_zamani"))


def sorgu(df):
    return df.groupBy("sensor_id").agg(F.avg("sicaklik").alias("ort_sicaklik")).collect()


def ortanca(xs):
    return sorted(xs)[len(xs) // 2]


# Isınma turu — ölçülmez: JVM/JIT, S3 bağlantı havuzu, JSON'un ilk okunması
tipli.write.mode("overwrite").option("compression", "snappy").parquet(HEDEF + "isinma/")
sorgu(spark.read.parquet(HEDEF + "isinma/"))
sorgu(spark.read.schema(HAM_SEMA).json(HAM))

# Yazma: her kodek TEKRAR kez, dönüşümlü sıra
yazma = {k: [] for k in KODEKLER}
for tur in range(TEKRAR):
    for k in KODEKLER:
        yol = f"{HEDEF}kodek={k}/"
        _, t, _ = olc(lambda: tipli.write.mode("overwrite").option("compression", k).parquet(yol))
        yazma[k].append(t)

s.append("")
s.append(f"{'biçim':<16}{'dosya':>7}{'boyut MiB':>12}{'JSON ÷ biçim':>14}{'yazma s (ortanca; 3 tur)':>34}")
s.append(f"{'JSON (ham)':<16}{n_json:>7}{mb(b_json):>12.1f}{1.0:>14.2f}{'—':>34}")
for k in KODEKLER:
    yol = f"{HEDEF}kodek={k}/"
    n, b = s3_boyut(spark, yol)
    t_yaz = ortanca(yazma[k])
    olcum_yaz("6", "Z2", f"Parquet {k} toplam boyut", mb(b), "MiB", betik=BETIK, not_=f"{n} dosya · {yol}")
    olcum_yaz("6", "Z2", f"Parquet {k} sıkıştırma oranı (JSON ÷ Parquet)", b_json / b, "kat", betik=BETIK)
    olcum_yaz("6", "Z2", f"Parquet {k} yazma süresi", t_yaz, "s", TEKRAR, yazma[k], BETIK,
              "ortanca · JSON okuma + dönüştürme + S3'e yazma · kodekler dönüşümlü sırayla")
    tum = ", ".join(f"{x:.1f}" for x in yazma[k])
    s.append(f"{'Parquet ' + k:<16}{n:>7}{mb(b):>12.1f}{b_json / b:>14.2f}{t_yaz:>12.1f}   ({tum})")

# ── 3) Aynı sorgu: JSON ↔ Parquet (her kodek), dönüşümlü sıra ──────────────
okunacak = {"JSON": lambda: spark.read.schema(HAM_SEMA).json(HAM)}
for k in KODEKLER:
    okunacak[f"Parquet {k}"] = (lambda yol=f"{HEDEF}kodek={k}/": spark.read.parquet(yol))
sureler = {ad: [] for ad in okunacak}
for tur in range(TEKRAR):
    for ad, oku in okunacak.items():
        _, t, _ = olc(lambda: sorgu(oku()))
        sureler[ad].append(t)

s.append("")
s.append(f"sorgu: sensör başına ortalama sıcaklık · {TEKRAR} kez dönüşümlü, ortanca (tüm süreler)")
t_j = ortanca(sureler["JSON"])
for ad, xs in sureler.items():
    t = ortanca(xs)
    olcum_yaz("6", "Z2", f"sorgu süresi {ad} (sensör başına ort. sıcaklık)", t, "s", TEKRAR, xs, BETIK, "ortanca · dönüşümlü sıra")
    ek = ""
    if ad != "JSON":
        olcum_yaz("6", "Z2", f"sorgu hızlanması JSON ÷ {ad}", t_j / t, "kat", betik=BETIK)
        ek = f"   JSON'dan {t_j / t:.1f} kat hızlı"
    s.append(f"  {ad:<16}{t:>8.2f} s   ({', '.join(f'{x:.2f}' for x in xs)}){ek}")

# ısınma çıktısını sil
jvm = spark._jvm
p = jvm.org.apache.hadoop.fs.Path(HEDEF + "isinma/")
p.getFileSystem(spark._jsc.hadoopConfiguration()).delete(p, True)

metin = "\n".join(s)
print(metin)
print("\n→ " + kanit_yaz("a6-bicim.txt", metin + "\n"))
spark.stop()
