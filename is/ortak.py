# -*- coding: utf-8 -*-
"""Toplu hat betiklerinin ortak parçaları (spark kapsayıcısında çalışır).

Kural: raporda geçen her sayı kanit/olcumler.csv'de olmalı. Bu yüzden her ölçüm olcum_yaz() ile,
ölçüldüğü anda, ne olduğu · kaç kez tekrarlandığı · hangi makinede alındığıyla birlikte dosyaya eklenir.
"""
import csv, json, os, time, urllib.request
from datetime import datetime, timezone, timedelta

from pyspark.sql import SparkSession, types as T

GRUP, SABLON = "B221210068", "iot"
HAM = "s3a://ham/iot/"                      # tarih=YYYY-MM-DD/parca-*.jsonl · üretici yazar
BOYUT = "s3a://ham/boyut/iot/sensorler.csv"
ISLENMIS = "s3a://islenmis/"
TABLOLAR = "s3a://tablolar/"

# Ana ölçüm makinesi (kanit/ortam.txt) — bütün ölçümler bu makinede alınır.
MAKINE = os.environ.get("MAKINE", "Reyhan · MONSTER ABRA A5 · i7-11800H 8c/16t · 32 GB (Docker 15,5 GB)")

KOK = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))     # /kit
KANIT = os.path.join(KOK, "kanit")
OLCUMLER = os.path.join(KANIT, "olcumler.csv")
ALANLAR = ["zaman", "adim", "bilesen", "olcum", "deger", "birim", "tekrar", "tum_degerler", "makine", "betik", "not"]

# Ham JSON'un şeması elle verilir: çıkarım (inference) bütün veriyi bir kez fazladan okur (H2).
HAM_SEMA = T.StructType([
    T.StructField("olay_zamani", T.StringType()),
    T.StructField("sensor_id", T.StringType()),
    T.StructField("bolge", T.StringType()),
    T.StructField("sicaklik", T.DoubleType()),
    T.StructField("nem", T.DoubleType()),
    T.StructField("titresim", T.DoubleType()),
])


def oturum(ad, **ayar):
    b = SparkSession.builder.appName(ad)
    for k, v in ayar.items():
        b = b.config(k, v)
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def olc(f, tekrar=1):
    """f'yi `tekrar` kez çalıştırır → (son sonuç, ortanca süre s, bütün süreler)."""
    sureler, sonuc = [], None
    for _ in range(tekrar):
        t0 = time.perf_counter()
        sonuc = f()
        sureler.append(time.perf_counter() - t0)
    return sonuc, sorted(sureler)[len(sureler) // 2], sureler


def olcum_yaz(adim, bilesen, olcum, deger, birim, tekrar=1, tum=None, betik="", not_=""):
    """Bir ölçümü kanit/olcumler.csv'ye ekler (dosya yoksa başlıkla oluşturur)."""
    os.makedirs(KANIT, exist_ok=True)
    yeni = not os.path.exists(OLCUMLER)
    with open(OLCUMLER, "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=ALANLAR)
        if yeni:
            w.writeheader()
        w.writerow({
            "zaman": datetime.now(timezone(timedelta(hours=3))).strftime("%Y-%m-%d %H:%M:%S"),
            "adim": adim, "bilesen": bilesen, "olcum": olcum,
            "deger": round(deger, 4) if isinstance(deger, float) else deger, "birim": birim,
            "tekrar": tekrar,
            "tum_degerler": ";".join(f"{x:.3f}" for x in tum) if tum else "",
            "makine": MAKINE, "betik": betik, "not": not_,
        })


def s3_boyut(spark, yol):
    """S3'teki bir önekin VERİ dosyası sayısı ve toplam baytı (_SUCCESS, _delta_log gibi işaretler hariç)."""
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(p):
        return 0, 0
    it = fs.listFiles(p, True)
    adet = bayt = 0
    while it.hasNext():
        f = it.next()
        tam = f.getPath().toString()
        if not f.getPath().getName().startswith(("_", ".")) and "/_temporary/" not in tam and "/_delta_log/" not in tam:
            adet += 1
            bayt += f.getLen()
    return adet, bayt


def son_tarama(spark):
    """Son SQL sorgusunun Scan düğümlerinden okunan dosya sayısı ve bayt (Spark UI REST API'si)."""
    sc = spark.sparkContext
    time.sleep(1.0)
    url = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/sql?details=true&planDescription=false&length=1000"
    son = max(json.load(urllib.request.urlopen(url)), key=lambda e: e["id"])
    dosya = bayt = 0
    for d in son.get("nodes", []):
        if d["nodeName"].startswith("Scan"):
            for m in d.get("metrics", []):
                v = m["value"].split("\n")[0].replace(",", "")
                if m["name"] == "number of files read":
                    dosya += int(float(v.split()[0]))
                elif m["name"] == "size of files read":
                    sayi, birim = v.split()[:2]
                    bayt += float(sayi) * {"B": 1, "KiB": 2**10, "MiB": 2**20, "GiB": 2**30}.get(birim, 1)
    return dosya, int(bayt)


def mb(b):
    return b / 2**20


def kanit_yaz(ad, metin):
    os.makedirs(KANIT, exist_ok=True)
    with open(os.path.join(KANIT, ad), "w", encoding="utf-8") as f:
        f.write(metin)
    return "kanit/" + ad
