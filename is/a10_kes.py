# -*- coding: utf-8 -*-
"""ADIM 10 · Z7 atomik yazma deneyi — milyonlarca satırlık bir yazmayı yarıda kes: Delta ↔ çıplak Parquet.

Doğrudan değil, is/a10_kes.sh ile çalıştırın (o, yazmayı Ctrl+C gibi keser):
    docker compose exec spark sh is/a10_kes.sh delta
    docker compose exec spark sh is/a10_kes.sh parquet

Adımlar (--adim):
  hazirla : 3 milyon ham olayı surum=1 olarak yaz (tam, kesilmeyen yazma)
  yaz     : aynı veriyi surum=2 olarak ÜZERİNE yaz (overwrite) — a10_kes.sh bunu yarıda keser
  denetle : kesmeden sonra tabloyu oku: kaç satır, hangi surum, klasörde ne kaldı
"""
import argparse
from pyspark.sql import functions as F
from ortak import oturum, olcum_yaz, kanit_yaz, HAM, HAM_SEMA, TABLOLAR, ISLENMIS

ap = argparse.ArgumentParser()
ap.add_argument("--bicim", required=True, choices=["delta", "parquet"])
ap.add_argument("--adim", required=True, choices=["hazirla", "yaz", "denetle"])
ap.add_argument("--etiket", default="ctrl-c", help="denetle: deney adı (ör. ctrl-c, kill-9)")
ap.add_argument("--not", dest="not_", default="", help="denetle: kesme ayrıntısı (a10_kes.sh verir)")
a = ap.parse_args()

BETIK = "is/a10_kes.py"
YOL = {"delta": TABLOLAR + "deney_kes/", "parquet": ISLENMIS + "deney_kes_parquet/"}[a.bicim]
spark = oturum(f"a10-kes-{a.bicim}-{a.adim}")


def kaynak(surum):
    return (spark.read.schema(HAM_SEMA).json(HAM)
            .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
            .withColumn("surum", F.lit(surum)))


def yaz(df):
    w = df.write.mode("overwrite")
    (w.format("delta").option("overwriteSchema", "true") if a.bicim == "delta" else w.format("parquet")).save(YOL)


def klasor():
    """Klasördeki bütün nesneler (gizli _temporary, _SUCCESS, _delta_log dahil)."""
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(YOL)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(p):
        return None
    it, adlar = fs.listFiles(p, True), []
    while it.hasNext():
        f = it.next()
        adlar.append((f.getPath().toString().replace(YOL, ""), f.getLen(), f.getModificationTime()))
    return adlar


if a.adim == "hazirla":
    yol = spark._jvm.org.apache.hadoop.fs.Path(YOL)                     # her deney temiz klasörle başlar
    yol.getFileSystem(spark._jsc.hadoopConfiguration()).delete(yol, True)
    yaz(kaynak(1))
    print(f"HAZIR {a.bicim}: {YOL} · surum=1 yazıldı", flush=True)

elif a.adim == "yaz":
    df = kaynak(2)
    import time
    print("YAZMA_BASLIYOR", flush=True)
    t0 = time.perf_counter()
    yaz(df)
    print(f"YAZMA_BITTI {time.perf_counter() - t0:.1f} s", flush=True)

else:
    s = [f"# is/a10_kes.py · {a.bicim} · {a.etiket}", f"tablo: {YOL}", f"kesme: {a.not_}",
         "beklenen (yazma kesildiyse): bir önceki tam yazmanın 3.000.000 satırı, hepsi surum=1", ""]
    try:
        df = spark.read.format(a.bicim).load(YOL)
        dag = {r["surum"]: r["count"] for r in df.groupBy("surum").count().collect()}
        n = sum(dag.values())
        okuma = f"okundu: {n:,} satır · surum dağılımı {dict(sorted(dag.items()))}"
    except Exception as e:
        n, dag = -1, {}
        okuma = "OKUNAMADI: " + str(e).split("\n")[0][:200]
    s.append(okuma)
    ad = klasor()
    if ad is None:
        s.append("klasör: YOK")
    else:
        veri = [x for x in ad if x[0].endswith(".parquet") and "_temporary" not in x[0]]
        gecici = [x for x in ad if "_temporary" in x[0]]
        s.append(f"klasör: {len(ad)} nesne · görünür Parquet {len(veri)} ({sum(x[1] for x in veri) / 2**20:.1f} MiB)"
                 f" · _temporary altında {len(gecici)} · _SUCCESS {'var' if any(x[0].endswith('_SUCCESS') for x in ad) else 'yok'}")
    if a.bicim == "delta" and ad:
        kayitli = {r["path"] for r in spark.read.json(YOL + "_delta_log/*.json").where("add IS NOT NULL")
                   .select("add.path").collect()}
        yetim = [x for x in veri if x[0].lstrip("/") not in kayitli]
        s.append(f"Delta günlüğünde hiç geçmeyen (kesilen yazmanın bıraktığı) Parquet: {len(yetim)}"
                 f" ({sum(x[1] for x in yetim) / 2**20:.1f} MiB) — okuyucu bunları görmez")
        if yetim:
            from datetime import datetime, timezone
            zz = sorted(datetime.fromtimestamp(x[2] / 1000, timezone.utc).strftime("%H:%M:%S") for x in yetim)
            s.append(f"  yetim dosyaların tamamlanma saati (UTC): {zz[0]} … {zz[-1]}  (sinyal saatiyle karşılaştırın)")
    if a.bicim == "delta":
        g = spark.sql(f"DESCRIBE HISTORY delta.`{YOL}`").orderBy("version").select("version", "operation").collect()
        s.append("Delta geçmişi: " + ", ".join(f"v{r['version']} {r['operation']}" for r in g))
    durum = ("SAĞLAM: önceki sürüm eksiksiz okunuyor" if n == 3_000_000 and set(dag) == {1}
             else "TAMAMLANDI: yeni sürüm eksiksiz okunuyor (yazma bitmiş)" if n == 3_000_000 and set(dag) == {2}
             else "BOZUK / VERİ KAYBI: ne eski ne yeni sürümün tamamı okunabiliyor")
    s.append("SONUÇ: " + durum)
    p = f"[{a.bicim}/{a.etiket}]"
    ADIM, BIL = ("14", "Z11") if a.etiket.startswith("s3-durdur") else ("10", "Z7")   # S3 durdurma = Z11 kırılma deneyi
    olcum_yaz(ADIM, BIL, f"{p} kesilen yazmadan sonra okunan satır", n, "satır", betik=BETIK,
              not_=f"beklenen 3000000 (surum=1) · {okuma[:120]} · {a.not_}")
    olcum_yaz(ADIM, BIL, f"{p} sonuç", 1 if durum.startswith("SAĞLAM") else 0, "1=sağlam", betik=BETIK, not_=durum)
    metin = "\n".join(s)
    print(metin)
    print("→ " + kanit_yaz(f"a10-kes-{a.bicim}-{a.etiket}.txt", metin + "\n"))
spark.stop()
