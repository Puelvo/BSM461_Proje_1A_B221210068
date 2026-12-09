#!/usr/bin/env python3
"""rapor/rapor.md -> PDF (başsız Chrome/Edge ile). Kullanım:
   python analiz/rapor_pdf.py [--ad BSM461_Proje_1-A_B221210068]
Çıktı: rapor/<ad>.pdf ; sayfa sayısı (toplam ve "Ekler" başlığı öncesi) yazdırılır."""
import argparse, re, subprocess, sys, tempfile
from pathlib import Path

try:
    import markdown
except ImportError:
    sys.exit("markdown yok: python -m pip install markdown")

KOK = Path(__file__).resolve().parent.parent
ADAYLAR = [
    r"C:\Users\b_fur\OneDrive\Masaüstü\chrome-win64\chrome.exe",
    r"C:\Program Files\Google\Chrome\Application\chrome.exe",
    r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
    r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
    r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
]
CSS = """
@page { size: A4; margin: 1.8cm 2cm; }
body { font-family: 'Times New Roman', Georgia, serif; font-size: 11pt; line-height: 1.2; }
h1 { font-size: 16pt; margin: .8em 0 .3em; page-break-after: avoid; }
h2 { font-size: 13pt; margin: .7em 0 .25em; page-break-after: avoid; }
h3 { font-size: 11.5pt; page-break-after: avoid; }
table { border-collapse: collapse; width: 100%; margin: .4em 0 .6em; font-size: 11pt; }
tr { page-break-inside: avoid; } thead { display: table-header-group; }
th, td { border: 1px solid #444; padding: 3px 5px; vertical-align: top; }
th { background: #e8e8e8; }
img { max-width: 100%; max-height: 10cm; display: block; margin: .3em auto; }
p:has(> img) { page-break-inside: avoid; text-align: center; }
pre { font-family: Consolas, monospace; font-size: 11pt; background: #f4f4f4; padding: 6px; white-space: pre-wrap; word-break: break-all; page-break-inside: avoid; }
code { font-family: Consolas, monospace; font-size: 11pt; word-break: break-all; }
hr { border: 0; border-top: 1px solid #aaa; }
"""

def html_yap(md_metin, kok):
    md_metin = re.sub(r"(!\[[^\]]*\]\()([^)]+)\)",
                      lambda m: m.group(1) + (kok / "rapor" / m.group(2)).resolve().as_uri() + ")",
                      md_metin)
    govde = markdown.markdown(md_metin, extensions=["tables", "fenced_code"])
    return f"<!DOCTYPE html><html lang='tr'><head><meta charset='utf-8'><style>{CSS}</style></head><body>{govde}</body></html>"

def tarayici():
    for a in ADAYLAR:
        if Path(a).exists():
            return a
    sys.exit("Chrome/Edge bulunamadı")

def yazdir(html, pdf):
    with tempfile.TemporaryDirectory() as t:
        h = Path(t) / "r.html"
        h.write_text(html, encoding="utf-8")
        pdf.parent.mkdir(parents=True, exist_ok=True)
        subprocess.run([tarayici(), "--headless", "--disable-gpu", "--no-pdf-header-footer",
                        "--allow-file-access-from-files", f"--user-data-dir={t}/p",
                        f"--print-to-pdf={pdf}", h.as_uri()],
                       check=True, capture_output=True, timeout=180)

def sayfa(pdf):
    try:
        from pypdf import PdfReader
        return len(PdfReader(str(pdf)).pages)
    except ImportError:
        return len(re.findall(rb"/Type\s*/Page[^s]", pdf.read_bytes()))

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--ad", default="BSM461_Proje_1-A_B221210068")
    a = ap.parse_args()
    md = (KOK / "rapor" / "rapor.md").read_text(encoding="utf-8")
    pdf = KOK / "rapor" / f"{a.ad}.pdf"
    yazdir(html_yap(md, KOK), pdf)
    toplam = sayfa(pdf)
    m = re.search(r"^# Ekler\s*$", md, re.M)
    if m:
        gecici = Path(tempfile.gettempdir()) / "rapor_ekler_haric.pdf"
        yazdir(html_yap(md[:m.start()], KOK), gecici)
        hariç = sayfa(gecici)
        gecici.unlink(missing_ok=True)
    else:
        hariç = toplam
    print(f"PDF: {pdf}\nSayfa: toplam {toplam}, ekler hariç {hariç} (sınır 25)")

if __name__ == "__main__":
    main()
