"""rapor/rapor.md içindeki sayıları kanıt dosyalarıyla karşılaştırır (yalnızca standart kütüphane).
Çalıştırma:  python -I analiz/rapor_kontrol.py
Sayı: ≥3 anlamlı hane ya da ondalık içerenler (1.234.567 ve 12,34 biçimleri). Kanıt: kanit/olcumler.csv
`deger` sütunu, kanit/*.txt, kanit/*.md, analiz/*.md. Eşleşme gösterilen duyarlığa yuvarlamayla yapılır."""
import csv, re, sys
from pathlib import Path
KOK = Path(__file__).resolve().parent.parent
SAYI = re.compile(r"(?<![\w.,/-])(\d{1,3}(?:\.\d{3})+(?:,\d+)?|\d+,\d+|\d+\.\d+|\d+)(?![\w])")

def deger(s):
    """(float, ondalık_hane) ya da None. 1.234.567 binlik, 12,34 ondalık; İngiliz 12.34 de kabul."""
    if re.fullmatch(r"\d{1,3}(\.\d{3})+(,\d+)?", s):
        t = s.replace(".", ""); o = t.split(",")[1] if "," in t else ""
        return float(t.replace(",", ".")), len(o)
    if "," in s:
        return float(s.replace(",", ".")), len(s.split(",")[1])
    if "." in s:
        return float(s), len(s.split(".")[1])
    return float(s), 0

def anlamli(s):
    return len(re.sub(r"\D", "", s).lstrip("0")) >= 3 or "," in s or "." in s

def kanit_sayilari():
    havuz = []
    with open(KOK / "kanit/olcumler.csv", encoding="utf-8", newline="") as f:
        for r in csv.DictReader(f):
            for kol in ("deger", "tum_degerler"):
                for p in re.split(r"[;|\s]+", r.get(kol) or ""):
                    try: havuz.append(float(p))
                    except ValueError: pass
    metin = ""
    for d, g in (("kanit", "*.txt"), ("kanit", "*.md"), ("analiz", "*.md")):
        for p in sorted((KOK / d).glob(g)):
            metin += p.read_text(encoding="utf-8", errors="replace") + "\n"
    for m in SAYI.finditer(metin):
        try: havuz.append(deger(m.group(1))[0])
        except ValueError: pass
        if re.fullmatch(r"\d+\.\d+", m.group(1)): havuz.append(float(m.group(1)))   # 2.492: binlik ya da ondalık
    return havuz

def eslesir(v, hane, havuz, tam):
    if v in tam: return True
    tol = 0.5 * 10 ** -hane
    return any(abs(h - v) <= tol + 1e-9 for h in havuz) if hane else False

def main():
    havuz = kanit_sayilari(); tam = set(havuz)
    sirali = sorted(havuz)
    eslesen = eslesmeyen = 0; sonuc = []
    for n, satir in enumerate((KOK / "rapor/rapor.md").read_text(encoding="utf-8").splitlines(), 1):
        for m in SAYI.finditer(satir):
            s = m.group(1)
            if not anlamli(s): continue
            try: v, hane = deger(s)
            except ValueError: continue
            # yuvarlama: kanıt değeri gösterilen duyarlığa yuvarlanınca eşit mi (yüzde/oran gibi dönüşümler için ayrıca %100'lük tolerans yok)
            ok = v in tam or (hane and any(abs(round(h, hane) - v) < 1e-9 for h in sirali if abs(h - v) < 10 ** -hane))
            if ok: eslesen += 1
            else:
                eslesmeyen += 1; sonuc.append((n, s))
    for n, s in sonuc: print(f"rapor.md:{n}: {s}")
    print(f"\neşleşen: {eslesen} · eşleşmeyen: {eslesmeyen}")

if __name__ == "__main__":
    main()
