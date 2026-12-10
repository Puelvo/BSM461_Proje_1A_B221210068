"""Adım 11 §6 tepe yük: akis_hatti.py --ilerleme günlüğü + üretici çıktılarından kanit/kirilma-deneyi-tepe.txt.

Kullanım (ana makinede, yerel Python):
  python -X utf8 analiz/a11_tepe.py <akis-tepe.log> <uretici-tepe-200.txt> ... <uretici-tepe-5000.txt>
Üretici dosya adındaki sayı istenen hızdır. Her hız 60 s; tetik 30 s olduğu için her hıza ~2 yığın düşer.
Kırılma ölçütü: yığın süresi > tetik (30 s) ya da giriş hızı > işlem hızı. Sonuçları olcumler.csv'ye de yazar.
"""
import csv, json, os, re, sys
from datetime import datetime, timezone, timedelta

TETIK_MS = 30_000
KART_TEPE = 480_000  # olay/s (kart 8 × 60.000)
KOK = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OLCUMLER = os.path.join(KOK, "kanit", "olcumler.csv")
CIKTI = os.path.join(KOK, "kanit", "kirilma-deneyi-tepe.txt")
ALANLAR = ["zaman", "adim", "bilesen", "olcum", "deger", "birim", "tekrar", "tum_degerler", "makine", "betik", "not"]


def tr(x, ond=0):
    s = f"{x:,.{ond}f}"
    return s.replace(",", "§").replace(".", ",").replace("§", ".")


def makine():
    with open(OLCUMLER, encoding="utf-8") as f:
        satirlar = list(csv.DictReader(f))
    return next(r["makine"] for r in reversed(satirlar) if r["makine"].startswith("Reyhan"))


def main():
    akis, ureticiler = sys.argv[1], sys.argv[2:]
    yiginlar = [json.loads(l[9:]) for l in open(akis, encoding="utf-8", errors="replace") if l.startswith("ILERLEME ")]
    hata = [l.strip() for l in open(akis, encoding="utf-8", errors="replace") if "falling behind" in l or " ERROR " in l]
    gonderilen = {}
    for p in ureticiler:
        h = int(re.search(r"(\d+)\D*$", os.path.basename(p)).group(1))
        m = re.search(r"toplam ([\d.]+) olay", open(p, encoding="utf-8", errors="replace").read())
        gonderilen[h] = int(m.group(1).replace(".", ""))

    dolu = [y for y in yiginlar if y["satir"] > 0]
    en = max(dolu, key=lambda y: y["giris_hizi"])
    asan = [y for y in dolu if y["sure_ms"] > TETIK_MS or y["giris_hizi"] > y["islem_hizi"]]
    o = ["# Z11 kırılma deneyi 4 — tepe yük (adim11-komutlar.md §6), ana makine, konu `sensorler` 6 bölüm",
         "# Akış: akis_hatti.py --ilerleme --katman b --cikti s3 (watermark 12 dk, tetik 30 s, tek Spark işi local[*])",
         "# Üretici: uretici.py --hiz H --sure 60, H = " + " → ".join(str(h) for h in sorted(gonderilen)) + " olay/s, art arda",
         f"# Betik: analiz/a11_tepe.py · kırılma ölçütü: yığın süresi > {TETIK_MS // 1000} s tetik ya da giriş hızı > işlem hızı",
         "", "## Üretici: istenen ↔ gerçek hız"]
    for h in sorted(gonderilen):
        o.append(f"  {h:>5} olay/s istendi → {tr(gonderilen[h])} olay / 60 s ≈ {tr(gonderilen[h] / 60)} olay/s")
    o += ["", "## Akış işi yığınları (--ilerleme; zaman UTC)",
          "  yığın  zaman     satır     giriş/s   işlem/s   süre (s)"]
    for y in yiginlar:
        o.append(f"  {y['yigin']:>5}  {y['zaman'][11:19]}  {tr(y['satir']):>8}  {tr(y['giris_hizi']):>8}  {tr(y['islem_hizi']):>8}  {tr(y['sure_ms'] / 1000, 1):>6}")
    o += ["", "## Sonuç",
          f"Tetiği aşan ya da işlem hızı girişin altında kalan yığın: {len(asan)} / {len(dolu)} (dolu yığın)",
          f"En yüksek giriş hızı: {tr(en['giris_hizi'])} olay/s (yığın {en['yigin']}); o yığında işlem hızı {tr(en['islem_hizi'])} olay/s, süre {tr(en['sure_ms'] / 1000, 1)} s",
          f"Yığın süresi aralığı (dolu yığınlar): {tr(min(y['sure_ms'] for y in dolu) / 1000, 1)}–{tr(max(y['sure_ms'] for y in dolu) / 1000, 1)} s",
          f"Kartın tepesi ÷ ulaşılan en yüksek giriş hızı: {tr(KART_TEPE)} ÷ {tr(en['giris_hizi'])} ≈ {tr(KART_TEPE / en['giris_hizi'])}×",
          "'falling behind' / ERROR satırı: " + (str(len(hata)) if hata else "0")]
    open(CIKTI, "w", encoding="utf-8", newline="\n").write("\n".join(o) + "\n")
    print("\n".join(o)); print("→", os.path.relpath(CIKTI, KOK))

    zaman = datetime.now(timezone(timedelta(hours=3))).strftime("%Y-%m-%d %H:%M:%S")
    mk = makine()
    satirlar = [(f"[tepe-{h}] üreticinin gönderdiği (60 s)", gonderilen[h], "olay") for h in sorted(gonderilen)]
    satirlar += [("[tepe] en yüksek giriş hızı", round(en["giris_hizi"], 1), "olay/s"),
                 ("[tepe] o yığında işlem hızı", round(en["islem_hizi"], 1), "olay/s"),
                 ("[tepe] o yığının süresi", round(en["sure_ms"] / 1000, 1), "s"),
                 ("[tepe] en uzun yığın süresi", round(max(y["sure_ms"] for y in dolu) / 1000, 1), "s"),
                 ("[tepe] tetiği aşan yığın", len(asan), "yığın")]
    with open(OLCUMLER, "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=ALANLAR)
        for ad, d, b in satirlar:
            w.writerow({"zaman": zaman, "adim": 11, "bilesen": "Z11", "olcum": ad, "deger": d, "birim": b,
                        "tekrar": 1, "tum_degerler": "", "makine": mk, "betik": "analiz/a11_tepe.py", "not": ""})


if __name__ == "__main__":
    main()
