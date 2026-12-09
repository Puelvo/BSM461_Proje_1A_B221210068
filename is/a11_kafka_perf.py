# -*- coding: utf-8 -*-
"""Adım 11.1 · Z3 — bir Kafka bölümünün kaldırdığı yazma hızı (analiz/adim11-komutlar.md §1, Ozan'ın komutları).

    python -I is/a11_kafka_perf.py          (ana makinede, Docker açıkken; yalnızca standart kütüphane)
    → kanit/a11-kafka-perf.txt + olcumler.csv adım 11 Z3

perf-1 (1 bölüm) ve perf-12 (12 bölüm) konularına kafka-producer-perf-test ile 2.000.000 × 143 bayt, acks=all.
Her konu için 1 ısınma + 3 tur, sıra dönüşümlü (1,12,12,1,1,12); ortanca alınır. Sonra Ozan'ın formülü:
bölüm ≥ tepe MB/s ÷ (bir bölümün MB/s'si × 0,7), dengesizlik payı a7_bolumleme.py'deki en yüklü/ortalama ile.
`sensorler` konusuna dokunmaz (N'yi Ozan seçer, konuyu §1'deki komutlarla o yeniden açar).
"""
import csv
import math
import re
import statistics
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

KOK = Path(__file__).resolve().parent.parent
MAKINE = "Reyhan · MONSTER ABRA A5 · i7-11800H 8c/16t · 32 GB (Docker 15,5 GB)"
BIN = "/opt/kafka/bin/"
N_KAYIT, BOYUT = 2_000_000, 143
TEPE_OLAY, OLAY_BAYT = 480_000, 142.5          # kart: 60.000 × 8; olcumler.csv adım 4 Z1 ortalama mesaj boyutu
DENGESIZLIK = {1: 1.0, 3: 1.09, 6: 1.22, 12: 1.35}   # kanit/a7-bolumleme.txt, crc32 (uretici.py'nin bölümleyicisi)
cikti = []
sys.stdout.reconfigure(encoding="utf-8")


def yaz(s=""):
    print(s)
    cikti.append(s)


def kafka(*arg):
    r = subprocess.run(["docker", "compose", "exec", "-T", "kafka", *arg], cwd=KOK, capture_output=True,
                       text=True, encoding="utf-8", errors="replace")
    return r.stdout + r.stderr


def olcum_yaz(olcum, deger, birim, tekrar=1, tum=None, not_=""):
    with open(KOK / "kanit/olcumler.csv", "a", newline="", encoding="utf-8") as f:
        csv.writer(f).writerow([datetime.now(timezone(timedelta(hours=3))).strftime("%Y-%m-%d %H:%M:%S"), "11", "Z3", olcum,
                                round(deger, 4) if isinstance(deger, float) else deger, birim, tekrar,
                                ";".join(f"{x:.3f}" for x in tum) if tum else "", MAKINE, "is/a11_kafka_perf.py", not_])


def kos(konu):
    o = kafka(BIN + "kafka-producer-perf-test.sh", "--topic", konu, "--num-records", str(N_KAYIT), "--record-size", str(BOYUT),
              "--throughput", "-1", "--producer-props", "bootstrap.servers=localhost:9092", "acks=all")
    m = list(re.finditer(r"(\d+) records sent, ([\d.]+) records/sec \(([\d.]+) MB/sec\), ([\d.]+) ms avg latency, ([\d.]+) ms max latency"
                   r"(?:, (\d+) ms 50th, (\d+) ms 95th, (\d+) ms 99th)?", o))
    if not m:
        raise SystemExit(f"perf-test çıktısı okunamadı:\n{o[-1500:]}")
    s = m[-1].groups()
    return {"kayit_s": float(s[1]), "mb_s": float(s[2]), "ort_ms": float(s[3]), "p99_ms": float(s[7] or "nan"), "satir": m[-1].group(0)}


yaz(f"# is/a11_kafka_perf.py · Adım 11.1 · Z3 · {datetime.now(timezone(timedelta(hours=3))):%d.%m.%Y %H.%M} · {MAKINE}")
yaz(f"# kafka-producer-perf-test (Kafka 4.0.0, tek düğüm, RF=1), {N_KAYIT:,} kayıt × {BOYUT} bayt, acks=all, --throughput -1")
for k, n in (("perf-1", 1), ("perf-12", 12)):
    kafka(BIN + "kafka-topics.sh", "--bootstrap-server", "localhost:9092", "--delete", "--topic", k)
for k, n in (("perf-1", 1), ("perf-12", 12)):
    yaz("  " + [x for x in kafka(BIN + "kafka-topics.sh", "--bootstrap-server", "localhost:9092", "--create", "--topic", k,
                                 "--partitions", str(n)).strip().splitlines() if "JAVA_TOOL" not in x][-1])

sonuc = {"perf-1": [], "perf-12": []}
yaz("\n## ısınma (kayda girmez)")
for k in ("perf-1", "perf-12"):
    r = kos(k)
    yaz(f"  {k:8s} {r['satir']}")
yaz("\n## 3 tur, sıra dönüşümlü")
for k in ("perf-1", "perf-12", "perf-12", "perf-1", "perf-1", "perf-12"):
    r = kos(k)
    sonuc[k].append(r)
    yaz(f"  {k:8s} {r['satir']}")

yaz("\n## ortanca")
ozet = {}
for k, n in (("perf-1", 1), ("perf-12", 12)):
    mb = [r["mb_s"] for r in sonuc[k]]; ks = [r["kayit_s"] for r in sonuc[k]]; p99 = [r["p99_ms"] for r in sonuc[k]]
    ozet[k] = statistics.median(mb)
    yaz(f"  {k:8s} {statistics.median(ks):>12,.0f} kayıt/s · {ozet[k]:7.2f} MB/s · p99 gecikme {statistics.median(p99):.0f} ms")
    olcum_yaz(f"Kafka üretici hızı, {n} bölüm (perf-test, acks=all, 143 bayt)", ozet[k], "MB/s", 3, mb, f"{k}; ortanca; tek düğüm")
    olcum_yaz(f"Kafka üretici hızı, {n} bölüm (perf-test, acks=all, 143 bayt)", round(statistics.median(ks)), "kayıt/s", 3, ks, k)
    olcum_yaz(f"Kafka üretici p99 gecikmesi, {n} bölüm", statistics.median(p99), "ms", 3, p99, k)

tepe = TEPE_OLAY * OLAY_BAYT / 1e6
bolum_mb = ozet["perf-1"]
ham = tepe / (bolum_mb * 0.7)
yaz(f"\n## Ozan'ın formülü (analiz/adim11-komutlar.md §1)")
yaz(f"  tepe = {TEPE_OLAY:,} olay/s × {OLAY_BAYT} bayt = {tepe:.1f} MB/s")
yaz(f"  bölüm ≥ {tepe:.1f} ÷ ({bolum_mb:.2f} × 0,7) = {ham:.2f} → en az {math.ceil(ham)}")
for n in sorted(DENGESIZLIK):
    if n >= math.ceil(ham):
        gerek = ham * DENGESIZLIK[n]
        yaz(f"  N={n:2d}: en yüklü bölüm ortalamanın {DENGESIZLIK[n]} katı → gereken {gerek:.2f} bölümlük hız "
            f"{'≤' if gerek <= n else '>'} {n} {'✓ yeter' if gerek <= n else '✗ yetmez'}")
yaz(f"  12 bölümün tek konuda toplam hızı {ozet['perf-12']:.2f} MB/s ({ozet['perf-12'] / bolum_mb:.2f} × 1 bölüm): "
    f"bu makinede bölüm eklemek hızı orantılı artırmıyor (tek disk, tek aracı)")
olcum_yaz("bölüm sayısı formülü: tepe MB/s ÷ (1 bölüm MB/s × 0,7)", round(ham, 3), "bölüm",
          not_=f"tepe {tepe:.1f} MB/s; 1 bölüm {bolum_mb:.2f} MB/s; karar Ozan")

for k in ("perf-1", "perf-12"):
    kafka(BIN + "kafka-topics.sh", "--bootstrap-server", "localhost:9092", "--delete", "--topic", k)
yaz("\nperf-1 ve perf-12 silindi; `sensorler` konusuna dokunulmadı (N kararı ve konunun yeniden açılması: Ozan, §1).")
(KOK / "kanit/a11-kafka-perf.txt").write_text("\n".join(cikti) + "\n", encoding="utf-8")
print("-> kanit/a11-kafka-perf.txt")
