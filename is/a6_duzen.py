# -*- coding: utf-8 -*-
"""ADIM 6 · Z4 nesne deposu ve dosya düzeni — tarih=…/ bölümleme ve küçük dosya problemi.

    docker compose exec spark spark-submit is/a6_duzen.py            # ~2-3 dk

Önkoşul: is/toplu_is_iskelet.py bir kez çalışmış (s3a://islenmis/iot/ yazılmış) ve is/a6_bicim.py çalışmış
(s3a://islenmis/iot_bicim/kodek=snappy/ yazılmış).

Aynı 3 milyon olayın üç düzeni karşılaştırılır (hepsi Parquet snappy):
  (a) bölümsüz                     islenmis/iot_bicim/kodek=snappy/   — klasör yok, gün filtresi bütün dosyaları açar
  (b) tarih=…/ (iskeletin çıktısı)  islenmis/iot/                      — dropDuplicates sonrası 8 görev × 14 gün
  (c) tarih=…/ + birleştirilmiş     islenmis/iot_gunluk/               — repartition("tarih"): her gün tek dosya
Ölçülen: dosya sayısı, ortalama dosya boyutu, S3 listeleme süresi, tek günlük sorgunun okuduğu dosya/bayt ve süresi,
planda PartitionFilters var mı. (c) sonraki adımların (Adım 8) girdisi olur.
"""
import re
from pyspark.sql import functions as F
from ortak import oturum, olc, olcum_yaz, s3_boyut, son_tarama, mb, kanit_yaz, ISLENMIS

BETIK = "is/a6_duzen.py"
TEKRAR = 3
GUN = "2026-12-01"                          # 14 günün ortasından bir gün
DUZEN = {
    "(a) bölümsüz": ISLENMIS + "iot_bicim/kodek=snappy/",
    "(b) tarih=…/ (iskelet)": ISLENMIS + "iot/",
    "(c) tarih=…/ + birleştirme": ISLENMIS + "iot_gunluk/",
}

spark = oturum("a6-duzen")
s = []

# (c)'yi üret: iskeletin çıktısını gün başına tek dosyaya birleştir
kaynak = spark.read.parquet(DUZEN["(b) tarih=…/ (iskelet)"])
_, t_bir, _ = olc(lambda: kaynak.repartition("tarih").write.mode("overwrite")
                  .partitionBy("tarih").parquet(DUZEN["(c) tarih=…/ + birleştirme"]))
olcum_yaz("6", "Z4", "küçük dosya birleştirme süresi (repartition tarih)", t_bir, "s", betik=BETIK,
          not_="islenmis/iot/ → islenmis/iot_gunluk/")
s.append(f"birleştirme (b → c): {t_bir:.1f} s")


def listele(yol):
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    it = fs.listFiles(p, True)
    n = 0
    while it.hasNext():
        it.next()
        n += 1
    return n


s.append("")
s.append(f"{'düzen':<30}{'dosya':>7}{'MiB':>8}{'ort. MiB':>10}{'liste s':>9}   "
         f"tek gün ({GUN}) sorgusu: okunan dosya · MiB · süre ({TEKRAR} kez ortanca)")
for ad, yol in DUZEN.items():
    n, b = s3_boyut(spark, yol)
    _, t_liste, tum_liste = olc(lambda: listele(yol), TEKRAR)
    kisa = ad.split()[0]
    olcum_yaz("6", "Z4", f"{kisa} dosya sayısı", n, "dosya", betik=BETIK, not_=f"{ad} · {yol}")
    olcum_yaz("6", "Z4", f"{kisa} toplam boyut", mb(b), "MiB", betik=BETIK, not_=ad)
    olcum_yaz("6", "Z4", f"{kisa} ortalama dosya boyutu", mb(b) / n, "MiB", betik=BETIK, not_=ad)
    olcum_yaz("6", "Z4", f"{kisa} S3 listeleme süresi", t_liste, "s", TEKRAR, tum_liste, BETIK,
              f"{ad} · listFiles(recursive) · ortanca")

    def sorgu_kur(yol=yol):                  # her turda yeni DataFrame (önbellek/yeniden kullanım olmasın)
        t = spark.read.parquet(yol)
        if "tarih" not in t.columns:
            t = t.withColumn("tarih", F.to_date("olay_zamani"))
        return t.filter(F.col("tarih") == GUN).groupBy("sensor_id").agg(F.avg("sicaklik"))

    _, t_s, tum_s = olc(lambda: sorgu_kur().collect(), TEKRAR)
    n_oku, b_oku = son_tarama(spark)
    plan = sorgu_kur()._jdf.queryExecution().executedPlan().toString()
    pf = re.search(r"PartitionFilters: \[([^\]]*)\]", plan)
    filtre = re.sub(r"#\d+", "", pf.group(1)) if pf and pf.group(1) else "yok"
    olcum_yaz("6", "Z4", f"{kisa} tek gün sorgusu süresi", t_s, "s", TEKRAR, tum_s, BETIK, f"{ad} · ortanca")
    olcum_yaz("6", "Z4", f"{kisa} tek gün sorgusu okunan dosya", n_oku, "dosya", betik=BETIK, not_=f"PartitionFilters: {filtre}")
    olcum_yaz("6", "Z4", f"{kisa} tek gün sorgusu okunan boyut", mb(b_oku), "MiB", betik=BETIK, not_=ad)
    s.append(f"{ad:<30}{n:>7}{mb(b):>8.1f}{mb(b) / n:>10.2f}{t_liste:>9.2f}   "
             f"{n_oku:>4} dosya · {mb(b_oku):>6.1f} MiB · {t_s:.2f} s   PartitionFilters: [{filtre}]")

metin = "\n".join(s)
print(metin)
print("\n→ " + kanit_yaz("a6-duzen.txt", metin + "\n"))
spark.stop()
