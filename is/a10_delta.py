# -*- coding: utf-8 -*-
"""ADIM 10 · Z7 tablo biçimi — ikinci yazma (hatalı kayıt düzeltme), DESCRIBE HISTORY, zaman yolculuğu.

    docker compose exec spark spark-submit is/a10_delta.py          # ~1 dk

Önkoşul: is/toplu_is.py çalışmış (s3a://tablolar/iot). Tekrar çalıştırılırsa düzeltilecek satır kalmaz (0 satır
güncellenir); baştan göstermek için önce toplu_is.py'yi yeniden çalıştırın.

İkinci yazma = hatalı kayıtları düzeltmek: toplu iş bölgesi boş olayları tabloda boş bırakıp yalnızca T1 sorgusunda
sensorler.csv ile dolduruyordu. Burada MERGE ile tabloda kalıcı olarak düzeltilir. Eski sürüm versionAsOf /
timestampAsOf ile okunur: düzeltmeden önceki hâl hâlâ okunabilir.
"""
import time
from delta.tables import DeltaTable
from pyspark.sql import functions as F, types as T
from ortak import oturum, olcum_yaz, kanit_yaz, s3_boyut, TABLOLAR, BOYUT

BETIK = "is/a10_delta.py"
TABLO = TABLOLAR + "iot"
spark = oturum("a10-delta")
s = []


def oku(**secenek):
    r = spark.read.format("delta")
    for k, v in secenek.items():
        r = r.option(k, v)
    return r.load(TABLO)


def ozet(df):
    o = df.agg(F.count("*").alias("n"), F.count(F.when(F.col("bolge").isNull(), 1)).alias("bos")).first()
    return o["n"], o["bos"]


dt = DeltaTable.forPath(spark, TABLO)
v_once = dt.history(1).first()["version"]
n_once, bos_once = ozet(oku())
s.append(f"Düzeltmeden önce: sürüm {v_once} · {n_once:,} olay · bölgesi boş {bos_once:,}")
if bos_once == 0:
    s.append("UYARI: düzeltilecek satır yok (tablo zaten düzeltilmiş). Baştan göstermek için önce is/toplu_is.py.")

# ── İkinci yazma: MERGE ile bölgesi boş olayları sensorler.csv'den düzelt ──────────────────────────
boyut = (spark.read.option("header", True)
         .schema(T.StructType([T.StructField("sensor_id", T.StringType()), T.StructField("bolge", T.StringType()),
                               T.StructField("model", T.StringType()), T.StructField("kurulum_yili", T.IntegerType())]))
         .csv(BOYUT).select("sensor_id", "bolge"))
t0 = time.perf_counter()
(dt.alias("t").merge(boyut.alias("b"), "t.sensor_id = b.sensor_id AND t.bolge IS NULL")
   .whenMatchedUpdate(set={"bolge": "b.bolge"}).execute())
t_merge = time.perf_counter() - t0
v_sonra = dt.history(1).first()["version"]
n_sonra, bos_sonra = ozet(oku())
s.append(f"MERGE sonrası   : sürüm {v_sonra} · {n_sonra:,} olay · bölgesi boş {bos_sonra:,}   (MERGE {t_merge:.1f} s)")

# ── DESCRIBE HISTORY ─────────────────────────────────────────────────────────────────────────────
GOSTER = ["numTargetRowsUpdated", "numTargetFilesAdded", "numTargetFilesRemoved", "numOutputRows", "numFiles",
          "numRemovedFiles", "numAddedFiles"]
gecmis = spark.sql(f"DESCRIBE HISTORY delta.`{TABLO}`").orderBy("version").collect()
s += ["", "DESCRIBE HISTORY delta.`s3a://tablolar/iot`", f"{'sürüm':>5}  {'zaman (UTC)':19}  {'işlem':8}  ölçüler"]
for g in gecmis:
    m = g["operationMetrics"] or {}
    olcu = " · ".join(f"{k}={m[k]}" for k in GOSTER if k in m)
    s.append(f"{g['version']:>5}  {str(g['timestamp'])[:19]:19}  {g['operation']:8}  {olcu}")
son = gecmis[-1]["operationMetrics"] or {}

# ── Zaman yolculuğu ──────────────────────────────────────────────────────────────────────────────
n_v, bos_v = ozet(oku(versionAsOf=v_once))
ts_once = [g for g in gecmis if g["version"] == v_once][0]["timestamp"]
n_t, bos_t = ozet(oku(timestampAsOf=str(ts_once)))
s += ["", "Zaman yolculuğu",
      f"  versionAsOf={v_once}              : {n_v:,} olay · bölgesi boş {bos_v:,}",
      f"  timestampAsOf='{str(ts_once)[:19]}' : {n_t:,} olay · bölgesi boş {bos_t:,}",
      f"  güncel (sürüm {v_sonra})             : {n_sonra:,} olay · bölgesi boş {bos_sonra:,}"]

ornek = oku(versionAsOf=v_once).where(F.col("bolge").isNull()).select("olay_zamani", "sensor_id").limit(1).collect()
if ornek:
    o = ornek[0]
    def satir(df):
        r = df.where((F.col("sensor_id") == o["sensor_id"]) & (F.col("olay_zamani") == F.lit(o["olay_zamani"]))) \
              .select("bolge").first()
        return r["bolge"] if r else "(yok)"
    s.append(f"  örnek olay {o['sensor_id']} · {o['olay_zamani']}: sürüm {v_once} bolge={satir(oku(versionAsOf=v_once))}"
             f" → sürüm {v_sonra} bolge={satir(oku())}")

# ── Depolama: eski sürümlerin dosyaları klasörde kalıyor ──────────────────────────────────────────
anlik = len(oku().inputFiles())
dosya, bayt = s3_boyut(spark, TABLO)
s += ["", "Depolama",
      f"  güncel sürümün okuduğu Parquet dosyası : {anlik}",
      f"  klasördeki bütün dosyalar (_delta_log dahil): {dosya} · {bayt / 2**20:.1f} MiB",
      "  Eski sürümlerin dosyaları zaman yolculuğu için silinmez; VACUUM saklama süresinden (varsayılan 7 gün)",
      "  eski olanları siler. Saklama 1095 gün → zaman yolculuğu penceresi ile depolama maliyeti arasında karar gerekir."]

olcum_yaz("10", "Z7", "MERGE ile düzeltilen olay (bölgesi boş → sensorler.csv)", int(son.get("numTargetRowsUpdated", 0)),
          "olay", betik=BETIK, not_=f"sürüm {v_once} → {v_sonra}")
olcum_yaz("10", "Z7", "MERGE süresi", t_merge, "s", betik=BETIK,
          not_=f"yeniden yazılan dosya: {son.get('numTargetFilesRemoved', '?')} çıkarıldı, {son.get('numTargetFilesAdded', '?')} eklendi")
olcum_yaz("10", "Z7", "versionAsOf ile eski sürümde bölgesi boş olay", bos_v, "olay", betik=BETIK, not_=f"versionAsOf={v_once}")
olcum_yaz("10", "Z7", "güncel sürümde bölgesi boş olay", bos_sonra, "olay", betik=BETIK, not_=f"sürüm {v_sonra}")
olcum_yaz("10", "Z7", "Delta klasöründeki dosya / güncel sürümün dosyası", dosya / anlik if anlik else 0, "kat", betik=BETIK,
          not_=f"{dosya} dosya klasörde, {anlik} güncel · {bayt / 2**20:.1f} MiB")

metin = "\n".join(s)
print(metin)
print("\n→ " + kanit_yaz("a10-delta.txt", "# is/a10_delta.py · Z7 ikinci yazma, DESCRIBE HISTORY, zaman yolculuğu\n\n" + metin + "\n"))
spark.stop()
