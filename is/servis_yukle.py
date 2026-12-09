# -*- coding: utf-8 -*-
"""Adım 9 · Z6 — servis tablolarını MongoDB'ye yükler, erişim desenlerinin gecikmesini (p50/p99) ölçer.

    docker compose --profile servis up -d mongo
    docker compose exec spark spark-submit is/servis_hazirla.py      ← önce: S3'e servis tabloları
    docker compose exec araclar python is/servis_yukle.py             → kanit/servis-mongo.txt

`araclar` kapsayıcısında çalışır (pymongo ve boto3 orada kurulu; Spark gerekmez). İstemci Docker ağının
içinde, uygulama sunucusunun duracağı yerde: ölçülen süre sorgunun gidiş-dönüşüdür (sürücü + ağ + MongoDB).

Ölçüm: her sorgu için 200 ısınma çağrısı, sonra 3 tur × 2.000 çağrı (dizinsiz deneme: 3 × 200); her çağrıda
parametre rastgele (sensör, saat, bölge). Raporlanan p99, üç turun p99'larının ortancası.
"""
import csv
import hashlib
import io
import os
import random
import statistics
import time
from collections import Counter
from datetime import datetime, timedelta, timezone

import boto3
import pyarrow.parquet as pq
from pymongo import ASCENDING, DESCENDING, MongoClient

KOK = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
KANIT = os.path.join(KOK, "kanit")
MAKINE = os.environ.get("MAKINE", "Reyhan · MONSTER ABRA A5 · i7-11800H 8c/16t · 32 GB (Docker 15,5 GB)")
BETIK = "is/servis_yukle.py"
SINIR_MS = 50                                       # senaryo kartı: servis sorgusu p99 ≤ 50 ms
TUR, CAGRI, ISINMA = 3, 2000, 200
random.seed(68)
cikti = []


def yaz(s=""):
    print(s)
    cikti.append(s)


def olcum_yaz(olcum, deger, birim, tekrar=1, tum=None, not_=""):
    """is/ortak.py'deki olcum_yaz ile aynı biçim (bu betik Spark'sız kapsayıcıda çalışır)."""
    with open(os.path.join(KANIT, "olcumler.csv"), "a", newline="", encoding="utf-8") as f:
        csv.writer(f).writerow([
            datetime.now(timezone(timedelta(hours=3))).strftime("%Y-%m-%d %H:%M:%S"), "9", "Z6", olcum,
            round(deger, 4) if isinstance(deger, float) else deger, birim, tekrar,
            ";".join(f"{x:.3f}" for x in tum) if tum else "", MAKINE, BETIK, not_])


# ── 1. S3'ten servis tablolarını oku ───────────────────────────────────────
s3 = boto3.client("s3", endpoint_url=os.environ.get("S3_ADRES", "http://s3:8333"),
                  aws_access_key_id="bsm461", aws_secret_access_key="bsm461-gizli", region_name="us-east-1")


def oku(ad):
    satir = []
    for o in s3.list_objects_v2(Bucket="islenmis", Prefix=f"servis/{ad}/").get("Contents", []):
        if o["Key"].endswith(".parquet"):
            govde = s3.get_object(Bucket="islenmis", Key=o["Key"])["Body"].read()
            satir += pq.read_table(io.BytesIO(govde)).to_pylist()
    return satir


def utc(z):
    return z.replace(tzinfo=timezone.utc) if z.tzinfo is None else z.astimezone(timezone.utc)


sensorler, sensor_saat, bolge_saat = oku("sensorler"), oku("sensor_saat"), oku("bolge_saat")
yaz("# is/servis_yukle.py · Adım 9 · Z6 servis deposu: MongoDB 7.0 (kit, --profile servis)")
yaz(f"# makine: {MAKINE} · istemci: araclar kapsayıcısı (Docker ağı içinde) · sınır: p99 ≤ {SINIR_MS} ms (kanit/senaryo.txt)")
yaz(f"girdi (s3://islenmis/servis/): sensorler {len(sensorler)} · sensor_saat {len(sensor_saat):,} · bolge_saat {len(bolge_saat)} satır")

# ── 2. Veri modeli ve yükleme ──────────────────────────────────────────────
db = MongoClient(os.environ.get("MONGO_ADRES", "mongodb://mongo:27017"), tz_aware=True).bsm461
for c in ("sensorler", "sensor_saat", "sensor_gun", "bolge_saat"):
    db.drop_collection(c)                                       # yeniden çalıştırmak güvenli (idempotent)

belge = {
    # Sensör kartı: bir sensörün her şeyi tek belgede (gömme): boyut + T2 anomali + son görülme. _id = sensor_id.
    "sensorler": [{"_id": r["sensor_id"], "bolge": r["bolge"], "model": r["model"], "kurulum_yili": r["kurulum_yili"],
                   "anomali": {"olay": r["olay"], "sayi": r["anomali"], "oran": r["anomali_orani"]},
                   "son": {"zaman": utc(r["son_zaman"]), "sicaklik": r["son_sicaklik"], "titresim": r["son_titresim"]}}
                  for r in sensorler],
    # (A) saat başına bir belge (referans: sensöre sensor_id ile bağlı). _id doğal anahtar → yeniden yükleme idempotent.
    "sensor_saat": [{"_id": f"{r['sensor_id']}|{utc(r['saat']):%Y-%m-%dT%H}", "sensor_id": r["sensor_id"],
                     "saat": utc(r["saat"]), "olay": r["olay"], "anomali": r["anomali"],
                     "sicaklik": {"ort": r["ort_sicaklik"], "max": r["en_yuksek_sicaklik"]},
                     "titresim": {"ort": r["ort_titresim"], "max": r["en_yuksek_titresim"]}} for r in sensor_saat],
    "bolge_saat": [{"_id": f"{r['bolge']}|{r['saat']:02d}", **r} for r in bolge_saat],
}
# (B) kova deseni: sensör-gün başına bir belge, o günün 24 saati içine gömülü dizi
kova = {}
for d in belge["sensor_saat"]:
    g = d["saat"].replace(hour=0)
    k = kova.setdefault((d["sensor_id"], g), {"_id": f"{d['sensor_id']}|{g:%Y-%m-%d}", "sensor_id": d["sensor_id"],
                                                "gun": g, "saatler": []})
    k["saatler"].append({x: d[x] for x in ("saat", "olay", "anomali", "sicaklik", "titresim")})
belge["sensor_gun"] = list(kova.values())

yaz("\n## Yükleme (insert_many, sıralı değil)")
for ad, docs in belge.items():
    t0 = time.perf_counter()
    db[ad].insert_many(docs, ordered=False)
    t = time.perf_counter() - t0
    st = db.command("collStats", ad)
    yaz(f"  {ad:12s} {len(docs):>7,} belge · {t:6.2f} s · ort. belge {st['avgObjSize']:,} bayt · veri {st['size'] / 2**20:.2f} MiB")
    olcum_yaz(f"MongoDB yükleme: {ad} belge sayısı", len(docs), "belge")
    olcum_yaz(f"MongoDB yükleme: {ad} ortalama belge boyutu", st["avgObjSize"], "bayt")

db.sensorler.create_index([("anomali.oran", DESCENDING)])
db.sensorler.create_index([("son.zaman", ASCENDING)])
db.sensor_saat.create_index([("sensor_id", ASCENDING), ("saat", DESCENDING)], name="sensor_saat")
db.sensor_gun.create_index([("sensor_id", ASCENDING), ("gun", DESCENDING)], name="sensor_gun")
db.bolge_saat.create_index([("bolge", ASCENDING), ("saat", ASCENDING)])
yaz("  dizinler: sensorler{anomali.oran:-1}, sensorler{son.zaman:1}, sensor_saat{sensor_id:1, saat:-1}, "
    "sensor_gun{sensor_id:1, gun:-1}, bolge_saat{bolge:1, saat:1}")

# ── 3. Erişim desenleri ve gecikme ─────────────────────────────────────────
idler = [d["_id"] for d in belge["sensorler"]]
bolgeler = sorted({d["bolge"] for d in belge["bolge_saat"]})
saatler = sorted({d["saat"] for d in belge["sensor_saat"]})
son_veri = max(d["son"]["zaman"] for d in belge["sensorler"])
uclar = saatler[24:]                                             # "son 24 saat" penceresinin sonu: ilk günden sonra


def son24_saat(hint=None):
    sid, t = random.choice(idler), random.choice(uclar)
    q = db.sensor_saat.find({"sensor_id": sid, "saat": {"$gt": t - timedelta(hours=24), "$lte": t}}).sort("saat", 1)
    return list(q.hint(hint) if hint else q)


def son24_kova():
    sid, t = random.choice(idler), random.choice(uclar)
    a = t - timedelta(hours=24)
    gunler = db.sensor_gun.find({"sensor_id": sid, "gun": {"$gte": a.replace(hour=0), "$lte": t.replace(hour=0)}})
    return [s for g in gunler for s in g["saatler"] if a < s["saat"] <= t]


DESEN = [  # (kod, soru, sorgu, kaynak, çağrı)
    ("S1", "sensör kartı (tek sensör)", lambda: db.sensorler.find_one({"_id": random.choice(idler)}), "T2 + A2", CAGRI),
    ("S2", "sensörün son 24 saati (A: saat başına belge)", son24_saat, "sensor_saat", CAGRI),
    ("S2-kova", "sensörün son 24 saati (B: sensör-gün kovası)", son24_kova, "sensor_gun", CAGRI),
    ("S2-dizinsiz", "S2, dizin kullanmadan (tam tarama)", lambda: son24_saat(hint=[("$natural", 1)]), "sensor_saat", 200),
    ("S3", "bölgenin günlük deseni (24 saat)", lambda: list(db.bolge_saat.find({"bolge": random.choice(bolgeler)}).sort("saat", 1)), "T1", CAGRI),
    ("S4", "en çok anomali veren 10 sensör", lambda: list(db.sensorler.find({}, {"anomali": 1, "model": 1, "bolge": 1}).sort("anomali.oran", -1).limit(10)), "T2", CAGRI),
    ("S5", "susan sensörler (son görülme > 15 dk önce)", lambda: list(db.sensorler.find({"son.zaman": {"$lt": son_veri - timedelta(minutes=15)}}, {"son": 1})), "A2", CAGRI),
]


def yuzdelik(x, p):
    x = sorted(x)
    return x[min(len(x) - 1, int(round(p / 100 * (len(x) - 1))))]


yaz(f"\n## Gecikme (ms) · {ISINMA} ısınma, {TUR} tur; tur başına çağrı sütunda · p99 = 3 turun p99 ortancası")
yaz(f"  {'kod':12s} {'çağrı':>6s} {'p50':>7s} {'p95':>7s} {'p99':>7s} {'en çok':>7s}  {'p99 (3 tur)':22s} sınır  soru")
ozet = {}
for kod, soru, f, kaynak, n in DESEN:
    for _ in range(min(ISINMA, n)):
        f()
    p50s, p95s, p99s, enler, sonuc_n = [], [], [], [], 0
    for _ in range(TUR):
        s = []
        for _ in range(n):
            t0 = time.perf_counter()
            r = f()
            s.append((time.perf_counter() - t0) * 1000)
            sonuc_n = len(r) if isinstance(r, list) else 1
        p50s.append(yuzdelik(s, 50)); p95s.append(yuzdelik(s, 95)); p99s.append(yuzdelik(s, 99)); enler.append(max(s))
    p50, p95, p99 = statistics.median(p50s), statistics.median(p95s), statistics.median(p99s)
    ozet[kod] = p99
    yaz(f"  {kod:12s} {n:>6} {p50:7.2f} {p95:7.2f} {p99:7.2f} {max(enler):7.2f}  "
        f"{'/'.join(f'{x:.2f}' for x in p99s):22s} {'✓' if p99 <= SINIR_MS else '✗'}      {soru} [{kaynak}] (son çağrı {sonuc_n} belge)")
    olcum_yaz(f"[{kod}] {soru}: p99 gecikme", round(p99, 3), "ms", TUR, p99s, f"{n} çağrı/tur, {ISINMA} ısınma; kaynak {kaynak}")
    olcum_yaz(f"[{kod}] {soru}: p50 gecikme", round(p50, 3), "ms", TUR, p50s, f"{n} çağrı/tur")

# ── 4. Sorgu planı: dizin ↔ tam tarama ─────────────────────────────────────
yaz("\n## S2 sorgu planı (explain executionStats, aynı sensör ve saat)")
sid, t = idler[0], uclar[len(uclar) // 2]
filtre = {"sensor_id": sid, "saat": {"$gt": t - timedelta(hours=24), "$lte": t}}
for ad, hint in [("dizinli", "sensor_saat"), ("dizinsiz", {"$natural": 1})]:
    e = db.command("explain", {"find": "sensor_saat", "filter": filtre, "sort": {"saat": 1}, "hint": hint},
                   verbosity="executionStats")["executionStats"]
    asama = e["executionStages"]
    while "inputStage" in asama and asama["stage"] not in ("IXSCAN", "COLLSCAN"):
        asama = asama["inputStage"]
    yaz(f"  {ad:9s} plan {asama['stage']:8s} · dönen {e['nReturned']} · incelenen belge {e['totalDocsExamined']:,} · "
        f"incelenen dizin anahtarı {e['totalKeysExamined']:,}")
    olcum_yaz(f"S2 sorgusu {ad}: incelenen belge", e["totalDocsExamined"], "belge", not_=f"plan {asama['stage']}, dönen {e['nReturned']}")
kat = 1095 / 14                                                   # veri 14 gün; saklama 1095 gün
yaz(f"  hesap: tam tarama belge sayısıyla doğrusal → 1095 günde {kat:.1f} kat belge, S2-dizinsiz p99 ≈ "
    f"{kat:.1f} × {ozet['S2-dizinsiz']:.2f} ms ≈ {kat * ozet['S2-dizinsiz'] / 1000:.1f} s (ölçülmedi)")

# ── 5. Shard anahtarı: monoton anahtarın riski (hesap; kitte tek düğüm, sharding yok) ──
yaz("\n## Shard anahtarı hesabı (4 shard varsayımı; MongoDB'nin hashed dizini gibi MD5 tabanlı dağıtım)")
son_saat = saatler[-1]
yeni = [d for d in belge["sensor_saat"] if d["saat"] == son_saat]
aralik = Counter("son aralık (en büyük saat)" for _ in yeni)                     # aralık bölümleme: yeni saat hep en sağdaki parçaya
hashed = Counter(int(hashlib.md5(d["sensor_id"].encode()).hexdigest(), 16) % 4 for d in yeni)
tum_hash = Counter(int(hashlib.md5(d["sensor_id"].encode()).hexdigest(), 16) % 4 for d in belge["sensor_saat"])
yaz(f"  son saatin yazımları ({son_saat:%Y-%m-%d %H}:00 UTC): {len(yeni)} belge")
yaz(f"  anahtar {{saat: 1}} (aralık, monoton): {dict(aralik)} → 4 shard'ın 1'i yazımların %100'ünü alır")
yaz(f"  anahtar {{sensor_id: 'hashed'}}: shard başına {[hashed[i] for i in range(4)]} → en yüklü ÷ ortalama "
    f"{max(hashed.values()) / (len(yeni) / 4):.2f}")
yaz(f"  bütün sensor_saat belgeleri hashed sensor_id ile: {[tum_hash[i] for i in range(4)]}")
olcum_yaz("shard hesabı: son saatin yazımları, monoton {saat} anahtarında en yüklü shard payı", 100, "%",
          not_="4 shard varsayımı; aralık bölümlemede yeni saat hep son parçaya")
olcum_yaz("shard hesabı: son saatin yazımları, hashed sensor_id'de en yüklü ÷ ortalama",
          round(max(hashed.values()) / (len(yeni) / 4), 2), "kat", not_=f"shard başına {[hashed[i] for i in range(4)]}")

open(os.path.join(KANIT, "servis-mongo.txt"), "w", encoding="utf-8").write("\n".join(cikti) + "\n")
print("\n→ kanit/servis-mongo.txt")
