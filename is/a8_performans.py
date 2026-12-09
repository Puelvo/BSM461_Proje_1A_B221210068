# -*- coding: utf-8 -*-
"""ADIM 8 · Z5 performans kararı — T2'de istatistik tablosunu broadcast etmek.

    docker compose exec spark spark-submit is/a8_performans.py          # ~2 dk

Önkoşul: is/toplu_is.py çalışmış (s3a://tablolar/iot Delta tablosu).

Sorun (kanit/explain-2.txt): T2'de 3 milyon olay, sensör başına istatistiklerle (200 satır) SortMergeJoin ile
birleşiyor. Plan anında Spark istatistik tablosunun küçük olduğunu bilmiyor (bir toplulaştırmanın sonucu), bu yüzden
Exchange (4) bütün olayları sensor_id'ye göre karıştırıyor (shuffle) ve iki taraf sıralanıyor (Sort 5, 12).

Karar: istat'a broadcast ipucu → küçük tablo her yürütücüye kopyalanır, büyük taraf yerinde kalır.
Yöntem: ısınma turu + ÖNCE/SONRA 3'er kez, dönüşümlü sırayla; her iki sürümün çalıştıktan sonraki SON planı
(AQE kararlarıyla birlikte) kanit/'e yazılır — AQE çalışma anında birleştirme stratejisini değiştirebilir.
"""
import re, time
from pyspark.sql import functions as F
from ortak import oturum, olcum_yaz, kanit_yaz, TABLOLAR

BETIK = "is/a8_performans.py"
TEKRAR = 3
spark = oturum("a8-performans")


def t2(yayin):
    tablo = spark.read.format("delta").load(TABLOLAR + "iot")
    istat = (tablo.groupBy("sensor_id")
                  .agg(F.avg("sicaklik").alias("m_s"), F.stddev("sicaklik").alias("s_s"),
                       F.avg("titresim").alias("m_t"), F.stddev("titresim").alias("s_t")))
    if yayin:
        istat = F.broadcast(istat)
    return (tablo.join(istat, "sensor_id")
                 .withColumn("anomali", (F.abs(F.col("sicaklik") - F.col("m_s")) > 3 * F.col("s_s")) |
                                        (F.abs(F.col("titresim") - F.col("m_t")) > 3 * F.col("s_t")))
                 .groupBy("sensor_id").agg(F.count("*").alias("olay"),
                                           F.count(F.when(F.col("anomali"), 1)).alias("anomali")))


SAYAC = [0]


def shuffle_bayt(grup):
    """Bu iş grubunun bütün aşamalarında shuffle'a yazılan toplam bayt (Spark UI REST API)."""
    import json, urllib.request
    sc = spark.sparkContext
    kok = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}"
    time.sleep(1.0)
    isler = [j for j in json.load(urllib.request.urlopen(kok + "/jobs")) if j.get("jobGroup") == grup]
    toplam = 0
    for sid in {s for j in isler for s in j["stageIds"]}:
        for st in json.load(urllib.request.urlopen(f"{kok}/stages/{sid}")):
            toplam += st.get("shuffleWriteBytes", 0)
    return toplam


def calistir(yayin):
    SAYAC[0] += 1
    grup = f"t2-{'yayin' if yayin else 'smj'}-{SAYAC[0]}"
    spark.sparkContext.setJobGroup(grup, grup)
    df = t2(yayin)
    t0 = time.perf_counter()
    sonuc = df.collect()
    sure = time.perf_counter() - t0
    son_plan = df._jdf.queryExecution().executedPlan().toString()     # AQE sonrası gerçekte çalışan plan
    return sure, son_plan, sorted((r["sensor_id"], r["olay"], r["anomali"]) for r in sonuc), shuffle_bayt(grup)


SURUM = {"önce (SortMergeJoin, ipucu yok)": False, "sonra (broadcast(istat))": True}
calistir(False); calistir(True)                                         # ısınma — ölçülmez

sureler = {ad: [] for ad in SURUM}
baytlar = {ad: [] for ad in SURUM}
planlar, sonuclar = {}, {}
for tur in range(TEKRAR):
    for ad, yayin in SURUM.items():
        t, p, r, b = calistir(yayin)
        sureler[ad].append(t)
        baytlar[ad].append(b)
        planlar[ad], sonuclar[ad] = p, r

ayni = sonuclar["önce (SortMergeJoin, ipucu yok)"] == sonuclar["sonra (broadcast(istat))"]
s = [f"T2 performans kararı · {TEKRAR} kez dönüşümlü + ısınma · sonuçlar aynı mı: {'EVET' if ayni else 'HAYIR'}", ""]
ortanca = {}
for ad, xs in sureler.items():
    o = sorted(xs)[len(xs) // 2]
    ortanca[ad] = o
    # executedPlan metni AQE'de hem "Final Plan" hem "Initial Plan" içerir — yalnızca gerçekte çalışan Final kısmı sayılır
    p = planlar[ad].split("== Initial Plan ==")[0]
    birlesim = re.findall(r"(SortMergeJoin|BroadcastHashJoin|ShuffledHashJoin)", p)
    exch = len(re.findall(r"Exchange (hashpartitioning|rangepartitioning|SinglePartition)", p))
    yayin = len(re.findall(r"BroadcastExchange", p))
    sb = sorted(baytlar[ad])[len(baytlar[ad]) // 2] / 2**20
    s.append(f"{ad:<34} ortanca {o:.2f} s   ({', '.join(f'{x:.2f}' for x in xs)})   shuffle yazılan {sb:.1f} MiB   "
             f"son plandaki birleştirmeler: {', '.join(birlesim)} · shuffle Exchange: {exch} · BroadcastExchange: {yayin}")
    olcum_yaz("8", "Z5", f"T2 süresi {ad}", o, "s", TEKRAR, xs, BETIK, "ortanca · dönüşümlü sıra · ısınma sonrası")
    olcum_yaz("8", "Z5", f"T2 shuffle'a yazılan veri {ad}", sb, "MiB", TEKRAR, [x / 2**20 for x in baytlar[ad]], BETIK,
              "ortanca · Spark UI REST: iş grubunun bütün aşamalarının shuffleWriteBytes toplamı")
    olcum_yaz("8", "Z5", f"T2 son plandaki shuffle Exchange sayısı {ad}", exch, "adet", betik=BETIK,
              not_="executedPlan (AQE sonrası) · birleştirmeler: " + ", ".join(birlesim))
    kanit_yaz("explain-2-" + ("sonra" if SURUM[ad] else "once") + "-son-plan.txt",
              f"# T2 · {ad} · çalıştıktan sonraki fiziksel plan (AQE kararları dahil)\n"
              f"# 'Final Plan' = gerçekte çalışan; 'Initial Plan' = AQE'den önceki tahmin\n\n{planlar[ad]}\n")

once, sonra = ortanca["önce (SortMergeJoin, ipucu yok)"], ortanca["sonra (broadcast(istat))"]
s.append("")
s.append(f"fark: {once:.2f} s → {sonra:.2f} s  ({(once - sonra) / once * 100:+.0f}% {'kısalma' if sonra < once else 'uzama'})")
olcum_yaz("8", "Z5", "T2 broadcast kararının süre değişimi (önce − sonra) ÷ önce", (once - sonra) / once * 100, "%",
          betik=BETIK, not_="pozitif = hızlandı")
metin = "\n".join(s)
print(metin)
print("\n→ " + kanit_yaz("a8-performans.txt", metin + "\n"))
spark.stop()
