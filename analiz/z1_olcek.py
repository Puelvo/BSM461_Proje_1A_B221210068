# Z1 ölçek hesabı: ölçülen bayt değerleri + senaryo kartı -> kanit/z1-olcek.txt
import re
from pathlib import Path
import pandas as pd

KOK = Path(__file__).resolve().parent.parent
df = pd.read_csv(KOK / "kanit" / "olcumler.csv", encoding="utf-8")
df["kayit"] = range(1, len(df) + 1)  # başlıktan sonraki kayıt sırası (1 tabanlı)

def bul(ad):
    s = df[df["olcum"] == ad]
    if s.empty:
        raise SystemExit(f"olcumler.csv içinde bulunamadı: {ad}")
    r = s.iloc[-1]
    return float(r["deger"]), int(r["kayit"])

kafka_b, kafka_s = bul("Kafka mesajı (üretici JSON) ortalama boyut")
json_b, json_s = bul("JSON olay başına bayt")
oran, oran_s = bul("Parquet zstd sıkıştırma oranı (JSON ÷ Parquet)")

kart = (KOK / "kanit" / "senaryo.txt").read_text(encoding="utf-8")
hiz = int(re.search(r"saniyede ([\d.]+) ölçüm", kart).group(1).replace(".", ""))
tepe_k = int(re.search(r"ortalamanın (\d+) katı", kart).group(1))
gun = int(re.search(r"(\d+) gün saklanır", kart).group(1))

GB, GiB, TB, TiB, MB, MiB = 1e9, 2**30, 1e12, 2**40, 1e6, 2**20
SN = 86400

def tr(x, n=2):
    return f"{x:,.{n}f}".replace(",", "X").replace(".", ",").replace("X", ".")

satirlar = []
def ekle(ad, deger, birim, kaynak):
    satirlar.append((ad, deger, birim, kaynak))

ek = lambda n: f"ölçüm: olcumler.csv satırı {n}"
ekle("Ortalama olay hızı", tr(hiz, 0), "olay/sn", "senaryo kartı")
ekle("Tepe çarpanı", tr(tepe_k, 0), "kat", "senaryo kartı")
ekle("Saklama süresi", tr(gun, 0), "gün", "senaryo kartı")
ekle("Kafka mesajı ortalama boyut", tr(kafka_b, 1), "bayt/olay", ek(kafka_s))
ekle("JSON olay başına bayt (S3 ham)", tr(json_b, 4), "bayt/olay", ek(json_s))
ekle("Parquet zstd sıkıştırma oranı", tr(oran, 4), "kat", ek(oran_s))

def blok(etiket, k):
    ekle(f"[{etiket}]", "", "", "")
    hz = hiz * k
    ev_gun = hz * SN
    ekle("Olay hızı (ortalama)", tr(hz, 0), "olay/sn", "hesap")
    ekle("Olay/gün", tr(ev_gun, 0), "olay/gün", "hesap")
    b_gun = ev_gun * json_b
    ekle("Ham JSON/gün", tr(b_gun / GB, 2), "GB/gün", "hesap")
    ekle("Ham JSON/gün", tr(b_gun / GiB, 2), "GiB/gün", "hesap")
    top = b_gun * gun
    ekle(f"Toplam ham JSON ({gun} gün)", tr(top / TB, 2), "TB", "hesap")
    ekle(f"Toplam ham JSON ({gun} gün)", tr(top / TiB, 2), "TiB", "hesap")
    pq = top / oran
    ekle("Toplam Parquet zstd", tr(pq / TB, 2), "TB", "hesap")
    ekle("Toplam Parquet zstd", tr(pq / TiB, 2), "TiB", "hesap")
    ort = hz * kafka_b
    ekle("Kafka alım hızı (ortalama)", tr(ort / MB, 2), "MB/sn", "hesap")
    ekle("Kafka alım hızı (tepe)", tr(ort * tepe_k / MB, 2), "MB/sn", "hesap")
    ekle("Kafka alım hızı (tepe)", tr(ort * tepe_k / MiB, 2), "MiB/sn", "hesap")
    ekle("Tepe olay hızı", tr(hz * tepe_k, 0), "olay/sn", "hesap")

blok("1× — senaryo kartı", 1)
blok("10× veri", 10)
blok("100× veri", 100)

w = [max(len(str(s[i])) for s in satirlar) for i in range(4)]
cikti = ["Z1 — ÖLÇEK HESABI (grup B221210068, şablon iot)",
         "Ölçülen girdi: olcumler.csv; hesaplar bu betikten (analiz/z1_olcek.py) gelir, olcumler.csv'ye EKLENMEZ.",
         "Not: 'satır' = başlıktan sonraki kayıt sırası (1 tabanlı). GB=10^9, GiB=2^30 bayt.",
         "Not: toplam ham boyut JSON bayt/olay (S3) ile, Kafka alım hızı Kafka mesaj boyutu ile hesaplanır.", ""]
cikti.append(f"{'Büyüklük':<{w[0]}}  {'Değer':>{w[1]}}  {'Birim':<{w[2]}}  Kaynak")
cikti.append("-" * (sum(w) + 10))
for a, d, b, k in satirlar:
    cikti.append(f"{a:<{w[0]}}  {d:>{w[1]}}  {b:<{w[2]}}  {k}")
(KOK / "kanit" / "z1-olcek.txt").write_text("\n".join(cikti) + "\n", encoding="utf-8")
print("\n".join(cikti))
