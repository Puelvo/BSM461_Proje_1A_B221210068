#!/usr/bin/env python3
"""Markdown rapor -> PDF (başsız Chrome/Edge ile). Kullanım:
   python analiz/rapor_pdf.py [--ad BSM461_Proje_1A_B221210068]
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
:root { --ana: #1f3a68; --acik: #e8eef7; --cizgi: #d3dae6; --zebra: #f6f8fb; --gri: #5a6275; }
@page { size: A4; margin: 1.7cm 1.9cm 1.9cm; @bottom-center { content: counter(page); font: 10pt Calibri, sans-serif; color: #5a6275; } }
@page :first { @bottom-center { content: none; } }
* { box-sizing: border-box; }
body { font-family: Cambria, Georgia, 'Times New Roman', serif; font-size: 11pt; line-height: 1.27; color: #1d2433; text-align: left; hyphens: auto; }
p { margin: .3em 0 .42em; orphans: 3; widows: 3; }
h1, h2, h3 { font-family: Calibri, 'Segoe UI', Arial, sans-serif; color: var(--ana); page-break-after: avoid; break-after: avoid; }
h1 { font-size: 17pt; margin: 1.15em 0 .5em; padding-bottom: .12em; border-bottom: 1.6px solid var(--ana); line-height: 1.2; }
h1 .no { display: inline-block; min-width: 1.35em; color: #fff; background: var(--ana); border-radius: 3px; padding: 0 .28em; margin-right: .4em; font-size: 15pt; text-align: center; }
h1 .z, h2 .z { font-size: 11pt; font-weight: normal; color: var(--gri); border: 1px solid var(--cizgi); border-radius: 3px; padding: 0 .3em; margin-left: .5em; vertical-align: .12em; }
h2 { font-size: 13pt; margin: .95em 0 .3em; }
h2 .no { color: #6f87b3; margin-right: .35em; }
h3 { font-size: 11.5pt; margin: .8em 0 .2em; color: #34405a; }
strong { color: #121a2b; }
code { font-family: Consolas, 'Courier New', monospace; font-size: 11pt; background: #f1f3f7; padding: 0 .08em; border-radius: 2px; word-break: break-word; }
pre { font-family: Consolas, monospace; font-size: 11pt; background: #f1f3f7; border-left: 3px solid #b8c3d8; padding: 6px 9px; white-space: pre-wrap; word-break: break-all; page-break-inside: avoid; }
pre code { background: none; padding: 0; }
ul, ol { margin: .3em 0 .55em; padding-left: 1.4em; } li { margin: .12em 0; }
table { border-collapse: collapse; width: 100%; margin: .15em 0 .8em; font-size: 11pt; line-height: 1.22; border-top: 2px solid var(--ana); border-bottom: 2px solid var(--ana); }
thead { display: table-header-group; } tr { page-break-inside: avoid; break-inside: avoid; }
th { background: var(--acik); color: var(--ana); font-family: Calibri, 'Segoe UI', Arial, sans-serif; text-align: left; font-weight: 700; border-bottom: 1.2px solid var(--ana); padding: 4px 6px; vertical-align: bottom; }
td { padding: 2px 6px; border-bottom: 1px solid var(--cizgi); vertical-align: top; }
tbody tr:nth-child(even) td { background: var(--zebra); }
td.n, th.n { text-align: right; font-variant-numeric: tabular-nums; white-space: nowrap; }
p.cap-t { margin: .8em 0 .25em; color: var(--gri); font-style: italic; page-break-after: avoid; break-after: avoid; }
p.cap-t strong { color: var(--ana); font-style: normal; font-family: Calibri, 'Segoe UI', Arial, sans-serif; }
p.cap-f { margin: .15em 1em .9em; color: var(--gri); font-style: italic; text-align: left; }
p.cap-f strong { color: var(--ana); font-style: normal; font-family: Calibri, 'Segoe UI', Arial, sans-serif; }
img { max-width: 100%; max-height: 9.5cm; display: block; margin: .5em auto .2em; }
p:has(> img) { page-break-inside: avoid; break-inside: avoid; page-break-after: avoid; break-after: avoid; text-align: center; margin-bottom: 0; }
p.vurgu { border-left: 3px solid var(--ana); background: var(--acik); padding: .35em .7em; border-radius: 0 3px 3px 0; }
p.bekliyor { border-left: 3px solid #c58b00; background: #fff6dc; padding: .3em .7em; border-radius: 0 3px 3px 0; }
hr { border: 0; border-top: 1px solid var(--cizgi); }
h1.ekler { page-break-before: always; break-before: page; font-size: 20pt; }
"""

KAPAK_RE = re.compile(r"<!-- KAPAK -->(.*?)<!-- /KAPAK -->", re.S)
KAPAK = dict(
    ders="BSM 461 BÜYÜK VERİYE GİRİŞ DÖNEM PROJESİ RAPORU",
    baslik="IoT SENSÖR TELEMETRİSİ İÇİN AKIŞ VE TOPLU VERİ İŞLEME HATTI")
KAPAK_CSS = """
.kapak { text-align: center; page-break-after: always; break-after: page; font-family: Calibri, 'Segoe UI', Arial, sans-serif; }
.kapak > img { max-height: none; width: 2.6cm; margin: 0 auto; }
.kapak p { margin: 0; text-align: center; }
.kapak .tc { font-size: 12pt; font-weight: 700; letter-spacing: .12em; margin-top: .25cm; color: var(--gri); }
.kapak .sau { font-size: 21pt; font-weight: 700; color: var(--ana); margin-top: .1cm; letter-spacing: .02em; }
.kapak .fak { font-size: 12.5pt; font-weight: 700; margin-top: .3cm; line-height: 1.5; color: #2b3550; }
.kapak .bant { height: 3px; background: var(--ana); margin: .55cm 3cm .45cm; }
.kapak .ders { font-size: 13pt; letter-spacing: .04em; color: var(--gri); font-weight: 700; }
.kapak .baslik { font-size: 19pt; font-weight: 700; color: var(--ana); margin: .35cm .5cm 0; line-height: 1.3; }
.kapak .icerik { text-align: left; margin-top: 1.1cm; font-family: Cambria, Georgia, serif; }
.kapak table.bilgi { border: 0; border-top: 2px solid var(--ana); border-bottom: 2px solid var(--ana); margin: 0 0 .5cm; }
.kapak table.bilgi td { border-bottom: 1px solid var(--cizgi); padding: 4px 8px; background: none !important; }
.kapak table.bilgi td.e { width: 4.2cm; font-family: Calibri, 'Segoe UI', Arial, sans-serif; font-weight: 700; color: var(--ana); background: var(--acik) !important; }
.kapak .icerik p { text-align: left; }
.kapak .icerik p.cap-t { margin-top: .2cm; }
.kapak .icerik table { margin-bottom: .2cm; }
"""

def kapak_html(blok, kok):
    k = KAPAK
    logo = (kok / "analiz" / "sau_logo.png").resolve().as_uri()
    satir, kalan = [], []
    for l in blok.strip().splitlines():
        m = re.match(r"-\s+\*\*(.+?):\*\*\s*(.*)", l)
        (satir if m else kalan).append(m.groups() if m else l)
    bilgi = "<table class='bilgi'>" + "".join(
        f"<tr><td class='e'>{e}</td><td>{markdown.markdown(v).replace('<p>', '').replace('</p>', '')}</td></tr>"
        for e, v in satir) + "</table>"
    ic = sifirla(markdown.markdown("\n".join(kalan), extensions=["tables"]))
    return (f"<div class='kapak'><img src='{logo}'>"
            "<p class='tc'>T.C.</p><p class='sau'>SAKARYA ÜNİVERSİTESİ</p>"
            "<p class='fak'>BİLGİSAYAR VE BİLİŞİM BİLİMLERİ FAKÜLTESİ<br>BİLGİSAYAR MÜHENDİSLİĞİ BÖLÜMÜ</p>"
            f"<div class='bant'></div><p class='ders'>{k['ders']}</p><p class='baslik'>{k['baslik']}</p>"
            f"<div class='icerik'>{bilgi}{ic}</div></div>")

SAYI_HUCRE = re.compile(r"^(?:[\s≈<>~+\-−]*\d[\d.,]*\s*(?:%|[A-Za-zµ°/]{1,6})?|[—–-])$")

def sifirla(h):
    """Tablo/şekil başlıklarına ve sayı hücrelerine sınıf, başlıklara numara etiketi ekler."""
    h = re.sub(r"<p>(<strong>Tablo \d+ —)", r"<p class='cap-t'>\1", h)
    h = re.sub(r"<p>(<strong>Şekil \d+ —)", r"<p class='cap-f'>\1", h)
    h = re.sub(r"<p>(<strong>\[BEKLİYOR)", r"<p class='bekliyor'>\1", h)
    h = re.sub(r"<p>(<strong>(?:Sonuç|Karar|Teslim garantisi)[.:])", r"<p class='vurgu'>\1", h)
    def tablo(m):
        satirlar = re.findall(r"<tr>(.*?)</tr>", m.group(0), flags=re.S)
        hucreler = [re.findall(r"<t([dh])>(.*?)</t[dh]>", r, flags=re.S) for r in satirlar]
        if not hucreler or any(len(r) != len(hucreler[0]) for r in hucreler):
            return m.group(0)
        sayisal = set()
        for k in range(len(hucreler[0])):
            govde = [re.sub(r"<[^>]+>", "", r[k][1]).strip() for r in hucreler if r[k][0] == "d"]
            if govde and all(SAYI_HUCRE.match(c) for c in govde if c):
                sayisal.add(k)
        if not sayisal:
            return m.group(0)
        def satir(sm):
            i = [0]
            def hc(cm):
                k = i[0]; i[0] += 1
                return f"<t{cm.group(1)} class='n'>" if k in sayisal else cm.group(0)
            return re.sub(r"<t([dh])>", hc, sm.group(0))
        return re.sub(r"<tr>.*?</tr>", satir, m.group(0), flags=re.S)
    h = re.sub(r"<table>.*?</table>", tablo, h, flags=re.S)
    return h

def basliklar(h):
    def z(t):
        m = re.match(r"(.*?)\s*\((Z\d+(?:,\s*Z\d+)*)\)\s*$", t)
        return (m.group(1) + f"<span class='z'>{m.group(2)}</span>") if m else t
    h = re.sub(r"<h1>(\d+)\.\s+(.*?)</h1>", lambda m: f"<h1><span class='no'>{m.group(1)}</span>{z(m.group(2))}</h1>", h)
    h = re.sub(r"<h2>(\d+\.\d+)\s+(.*?)</h2>", lambda m: f"<h2><span class='no'>{m.group(1)}</span>{z(m.group(2))}</h2>", h)
    h = re.sub(r"<h1>(Ekler)</h1>", r"<h1 class='ekler'>\1</h1>", h)
    return h

def html_yap(md_metin, kok):
    kapak = ""
    m = KAPAK_RE.search(md_metin)
    if m:
        kapak = kapak_html(m.group(1), kok)
        md_metin = md_metin[:m.start()] + md_metin[m.end():]
    md_metin = re.sub(r"(!\[[^\]]*\]\()([^)]+)\)",
                      lambda m: m.group(1) + (kok / "rapor" / m.group(2)).resolve().as_uri() + ")",
                      md_metin)
    govde = basliklar(sifirla(markdown.markdown(md_metin, extensions=["tables", "fenced_code"])))
    return f"<!DOCTYPE html><html lang='tr'><head><meta charset='utf-8'><style>{CSS}{KAPAK_CSS}</style></head><body>{kapak}{govde}</body></html>"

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
    ap.add_argument("--ad", default="BSM461_Proje_1A_B221210068")
    ap.add_argument("--girdi", default=str(KOK / "rapor" / "rapor.md"))
    ap.add_argument("--cikti", default=None, help="PDF yolu (varsayılan rapor/<ad>.pdf)")
    ap.add_argument("--html", default=None, help="ara HTML dosyasının da yazılacağı yol")
    a = ap.parse_args()
    md = Path(a.girdi).read_text(encoding="utf-8")
    pdf = Path(a.cikti) if a.cikti else KOK / "rapor" / f"{a.ad}.pdf"
    kp = 1 if KAPAK_RE.search(md) else 0  # kapak sayfası sayıma girmez
    html = html_yap(md, KOK)
    if a.html:
        Path(a.html).parent.mkdir(parents=True, exist_ok=True)
        Path(a.html).write_text(html, encoding="utf-8")
    yazdir(html, pdf)
    toplam = sayfa(pdf) - kp
    m = re.search(r"^# Ekler\s*$", md, re.M)
    if m:
        gecici = Path(tempfile.gettempdir()) / "rapor_ekler_haric.pdf"
        yazdir(html_yap(md[:m.start()], KOK), gecici)
        hariç = sayfa(gecici) - kp
        gecici.unlink(missing_ok=True)
    else:
        hariç = toplam
    print(f"PDF: {pdf}\nSayfa: toplam {toplam}, ekler hariç {hariç} (sınır 25)")

if __name__ == "__main__":
    main()
