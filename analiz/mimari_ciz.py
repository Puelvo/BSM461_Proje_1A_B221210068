# -*- coding: utf-8 -*-
"""Z0 — doldurulmuş omurga şeması → kanit/mimari.svg (yalnızca standart kütüphane).

    python -I analiz/mimari_ciz.py
    PNG (sunumun ilk slaydı, 1600×900): Chrome --headless=new --window-size=1600,900 --screenshot=kanit/mimari.png kanit/mimari.svg

Sürümler çalışan kapsayıcılardan ve depodaki ayarlardan okundu (10.12.2026): docker-compose.yml (kafka 4.0.0,
seaweedfs 4.48, spark 3.5.3, mongo:7.0 → mongod 7.0.50), spark-defaults.conf (delta-spark 3.2.1, hadoop-aws 3.3.4,
spark-sql-kafka 3.5.3), araclar (confluent-kafka/librdkafka 2.6.1, Python 3.12.16, pymongo 4.10.1),
kafka-topics --describe sensorler (o an kit varsayılanı 3 bölüm, RF=1; Adım 11'de konu N = 6 ile yeniden açıldı, şema 6 gösterir). Ok numaraları rapordaki garanti tablosunun (Tablo 4) satırlarıdır.
"""
from html import escape
from pathlib import Path

KOK = Path(__file__).resolve().parent.parent
W, H = 1600, 900
AKIS, TOPLU, SUNUM = "#257de0", "#f47230", "#666666"     # kategorik 1, 2 ve nötr
YAZI, IKINCIL, CERCEVE, ZEMIN = "#191919", "#666666", "#c8c8c8", "#ffffff"
p = []


def kutu(x, y, w, h, rol, urun, satirlar):
    p.append(f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="8" fill="{ZEMIN}" stroke="{CERCEVE}" stroke-width="1.5"/>')
    p.append(f'<text x="{x + 14}" y="{y + 24}" font-size="12" fill="{IKINCIL}" letter-spacing=".6">{escape(rol.replace("i", "İ").upper())}</text>')
    yy = y + 48
    for parca in urun.split("\n"):
        p.append(f'<text x="{x + 14}" y="{yy}" font-size="16" font-weight="600" fill="{YAZI}">{escape(parca)}</text>')
        yy += 21
    yy += 6
    for s in satirlar:
        p.append(f'<text x="{x + 14}" y="{yy}" font-size="13" fill="{YAZI}">{escape(s)}</text>')
        yy += 19


def ok(noktalar, renk, no=None, no_yer=None, kesik=False):
    d = "M" + " L".join(f"{x},{y}" for x, y in noktalar)
    p.append(f'<path d="{d}" fill="none" stroke="{renk}" stroke-width="2.5" '
             f'{"stroke-dasharray=\"7 6\" " if kesik else ""}marker-end="url(#uc-{renk[1:]})"/>')
    if no:
        cx, cy = no_yer
        p.append(f'<circle cx="{cx}" cy="{cy}" r="13" fill="{ZEMIN}" stroke="{renk}" stroke-width="2"/>'
                 f'<text x="{cx}" y="{cy + 5}" font-size="14" font-weight="700" text-anchor="middle" fill="{YAZI}">{no}</text>')


# ── üst sıra: akış omurgası ──────────────────────────────────────────────
BW, BH, UY = 216, 214, 116
X = [24 + i * 262 for i in range(6)]
kutu(X[0], UY, BW, BH, "Olay kaynağı", "200 IoT sensörü\n(benzetim)",
     ["araclar/uretici.py", "Python 3.12.16", "7 bölge · 5 model", "kart: 60.000 ölçüm/s,", "tepe 8×"])
kutu(X[1], UY, BW, BH, "Toplama", "Kafka üretici\nistemcisi",
     ["confluent-kafka /", "librdkafka 2.6.1", "acks=all · idempotent", "lz4 · linger 20 ms", "anahtar: sensor_id"])
kutu(X[2], UY, BW, BH, "Günlük / kuyruk", "Apache Kafka 4.0.0\n(KRaft)",
     ["konu: sensorler", "6 bölüm · RF=1", "tek düğüm", "(üretimde 3 düğüm,", "RF=3, min.insync=2)"])
kutu(X[3], UY, BW, BH, "Akış işleme", "Spark 3.5.3\nStructured Streaming",
     ["is/akis_hatti.py · pencere 1 dk", "A uyarı: wm 30 s,", "  update, tetik 10 s", "B doğruluk: wm 12 dk,", "  append → Delta, 30 s"])
kutu(X[4], UY, BW, BH, "Servis deposu", "MongoDB 7.0.50",
     ["db bsm461:", "sensorler · sensor_saat", "· bolge_saat", "p99 0,36–0,53 ms", "(sınır 50 ms)"])
kutu(X[5], UY, BW, BH, "Sunum", "Python HTML pano",
     ["is/pano.py →", "analiz/pano.html", "10 s'de bir yenilenir", "pymongo 4.10.1", "+ Spark UI (izleme)"])

# ── alt sıra: toplu hat ──────────────────────────────────────────────────
AY = 540
S3X, S3W = 286, 474
TX, TW = 900, 330
kutu(S3X, AY, S3W, 228, "Ham depolama · nesne deposu", "SeaweedFS 4.48 (S3 API)",
     ["s3://ham/iot/tarih=…/  JSON satırları (14 gün, 410,67 MiB)",
      "s3://ham/boyut/iot/sensorler.csv  (200 sensör)",
      "s3a://tablolar/iot  Delta, tarih=…/, gün başına 1 dosya",
      "s3a://islenmis/akis/iot_dogruluk  Delta (B katmanı)",
      "s3a://islenmis/servis/  MongoDB'ye yüklenecek tablolar",
      "tek düğüm, tek kopya"])
kutu(TX, AY, TW, 228, "Toplu işleme", "Spark 3.5.3 + Delta Lake 3.2.1",
     ["hadoop-aws 3.3.4 (s3a) · local[*]",
      "is/toplu_is.py: tekrar ayıkla → temizle",
      "  → sensorler.csv ile join → T1, T2",
      "is/a10_delta.py: MERGE, zaman yolculuğu",
      "is/servis_hazirla.py → s3://islenmis/servis/",
      "is/servis_yukle.py (araclar) → MongoDB"])

# ── oklar (numara = Tablo 4 satırı) ──────────────────────────────────────
OY = UY + 120
for i, (renk, no) in enumerate([(AKIS, "1"), (AKIS, "2"), (AKIS, "3")]):
    x0, x1 = X[i] + BW, X[i + 1]
    ok([(x0 + 2, OY), (x1 - 4, OY)], renk, no, ((x0 + x1) / 2, OY - 26))
ok([(X[3] + BW + 2, OY), (X[4] - 4, OY)], AKIS, kesik=True)                                   # A → MongoDB: tasarım
ok([(X[4] + BW + 2, OY), (X[5] - 4, OY)], SUNUM, "8", ((X[4] + BW + X[5]) / 2, OY - 26))
ax = X[3] + 40                                                                                # ④ B katmanı → S3 Delta
ok([(ax, UY + BH + 2), (ax, 640), (S3X + S3W + 4, 640)], AKIS, "4", (ax, 470))
kx = X[0] + 90                                                                                # ⑤ toplu üretim → S3 ham
ok([(kx, UY + BH + 2), (kx, 640), (S3X - 4, 640)], TOPLU, "5", (kx, 470))
ok([(S3X + S3W + 2, 720), (TX - 4, 720)], TOPLU, "6", ((S3X + S3W + TX) / 2, 694))           # ⑥ S3 → toplu
tx = X[4] + 110                                                                               # ⑦ toplu → MongoDB
ok([(tx, AY - 2), (tx, UY + BH + 4)], TOPLU, "7", (tx + 26, 470))

# kesik okun açıklaması
for i, s in enumerate(["kesik ok: A katmanının", "sensorler.son'a upsert'i", "tasarım, kodlanmadı;", "uyarı bugün konsola"]):
    p.append(f'<text x="{X[3] + 76}" y="{392 + i * 18}" font-size="12" fill="{IKINCIL}">{escape(s)}</text>')

# ── başlık, açıklama, dipnot ─────────────────────────────────────────────
bas = [f'<text x="24" y="44" font-size="26" font-weight="700" fill="{YAZI}">Omurga şeması — B221210068 · IoT sensör telemetrisi ve anomali</text>',
       f'<text x="24" y="74" font-size="14" fill="{IKINCIL}">Kutuda: rol · ürün ve sürüm · bizim ayarımız. Oktaki numara = garanti tablosunun (Tablo 4) satırı. '
       f'Hepsi tek bilgisayarda Docker\'da; kit sadeleştirmeleri ve üretim karşılığı Tablo 5.</text>']
ly = 822
lej = [(AKIS, False, "akış hattı (Kafka → Spark Streaming)"), (TOPLU, False, "toplu hat (S3 → Spark → Delta → MongoDB)"),
       (SUNUM, False, "sunum"), (AKIS, True, "tasarım, kodlanmadı")]
lx = 24
for renk, kesik, ad in lej:
    p.append(f'<line x1="{lx}" y1="{ly}" x2="{lx + 34}" y2="{ly}" stroke="{renk}" stroke-width="2.5"'
             f'{" stroke-dasharray=\"7 6\"" if kesik else ""}/>'
             f'<text x="{lx + 44}" y="{ly + 5}" font-size="13" fill="{YAZI}">{escape(ad)}</text>')
    lx += 60 + 7.2 * len(ad)
p.append(f'<text x="24" y="866" font-size="12" fill="{IKINCIL}">Kaynak: docker-compose.yml, spark-defaults.conf, araclar/uretici.py, is/*.py; '
         f'sürümler çalışan kapsayıcılardan okundu (10.12.2026). Üretim: analiz/mimari_ciz.py</text>')

uclar = "".join(f'<marker id="uc-{r[1:]}" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto">'
                f'<path d="M0,0 L10,5 L0,10 z" fill="{r}"/></marker>' for r in (AKIS, TOPLU, SUNUM))
svg = (f'<?xml version="1.0" encoding="UTF-8"?>\n<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" viewBox="0 0 {W} {H}" '
       f'font-family="Segoe UI, system-ui, sans-serif" role="img" aria-label="Omurga şeması">'
       f'<defs>{uclar}</defs><rect width="{W}" height="{H}" fill="#f5f5f4"/>{"".join(bas)}{"".join(p)}</svg>\n')
(KOK / "kanit" / "mimari.svg").write_text(svg, encoding="utf-8")
print("-> kanit/mimari.svg")
