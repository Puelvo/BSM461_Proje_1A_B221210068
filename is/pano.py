# -*- coding: utf-8 -*-
"""Adım 12 · Z9 — sensör izleme panosu: MongoDB servis deposundan (Z6) okur, tek dosyalık HTML pano üretir.

    docker compose exec araclar python is/pano.py                       → analiz/pano.html (bir kez)
    docker compose exec araclar python is/pano.py --aralik 10 --tur 0   → her 10 s'de yeniden üret (Ctrl+C ile dur)

Pano tarayıcıda açılır ve kendini `--aralik` saniyede bir yeniler (meta refresh); veri her üretimde
MongoDB'den taze okunur. Sorgular Z6'nın erişim desenleridir: S1 kart, S2 son 24 saat, S3 bölge deseni,
S4 en çok anomali, S5 susan sensörler (kanit/servis-mongo.txt'teki p99 ölçümleri). Dış kütüphane yok:
grafikler satır içi SVG, `araclar` kapsayıcısındaki pymongo yeter.
"""
import argparse
import csv
import html
import os
import time
from datetime import datetime, timedelta, timezone

from pymongo import MongoClient

KOK = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CIKIS = os.path.join(KOK, "analiz", "pano.html")
MAKINE = os.environ.get("MAKINE", "Reyhan · MONSTER ABRA A5 · i7-11800H 8c/16t · 32 GB (Docker 15,5 GB)")
TR = timezone(timedelta(hours=3))
SUSMA_DK = 15
MAVI = ["#cce3fd", "#b6d5f8", "#9dc8f7", "#84b9f3", "#6aabf1", "#519ced", "#338ced",
        "#257de0", "#2370cd", "#1b64be", "#1757ac", "#0f4a96", "#0e3d7e"]   # ardışık ölçek 100→700


def e(x):
    return html.escape(str(x))


def sayi(x, h=0):
    s = f"{x:,.{h}f}"
    return s.replace(",", "§").replace(".", ",").replace("§", ".")


def veri_oku(db):
    sensorler = list(db.sensorler.find({}, {"anomali": 1, "son": 1, "bolge": 1, "model": 1}))
    son_veri = max(s["son"]["zaman"] for s in sensorler)
    top10 = list(db.sensorler.find({}, {"anomali": 1, "model": 1, "bolge": 1}).sort("anomali.oran", -1).limit(10))   # S4
    susan = list(db.sensorler.find({"son.zaman": {"$lt": son_veri - timedelta(minutes=SUSMA_DK)}}, {"son": 1}))      # S5
    bolge = list(db.bolge_saat.find({}).sort([("bolge", 1), ("saat", 1)]))                                            # S3
    secili = top10[0]["_id"]
    son24 = list(db.sensor_saat.find({"sensor_id": secili, "saat": {"$gt": son_veri - timedelta(hours=24),
                                                                     "$lte": son_veri}}).sort("saat", 1))           # S2
    return sensorler, son_veri, top10, susan, bolge, secili, son24


def kutu(baslik, deger, alt, durum=None):
    rozet = ""
    if durum == "iyi":
        rozet = '<span class="rozet iyi">✓ yok</span>'
    elif durum == "uyari":
        rozet = '<span class="rozet kritik">! var</span>'
    return (f'<div class="kutu"><div class="kb">{e(baslik)}</div><div class="kd">{deger}{rozet}</div>'
            f'<div class="ka">{e(alt)}</div></div>')


def cubuk_grafik(top10):
    G, sol, sag, h, ara = 560, 96, 56, 22, 8
    enb = max(r["anomali"]["oran"] for r in top10)
    olcek = lambda v: (G - sol - sag) * v / enb
    y0, parca = 8, []
    for i, r in enumerate(top10):
        y = y0 + i * (h + ara)
        w = olcek(r["anomali"]["oran"])
        ipucu = (f'{r["_id"]} · {r["model"]} · {r["bolge"]}: {sayi(r["anomali"]["oran"] * 100, 2)} % '
                 f'({sayi(r["anomali"]["sayi"])} / {sayi(r["anomali"]["olay"])} olay)')
        parca.append(
            f'<g class="isaret"><title>{e(ipucu)}</title>'
            f'<rect x="{sol}" y="{y - ara / 2}" width="{G - sol}" height="{h + ara}" fill="transparent"/>'
            f'<path d="M{sol},{y} h{max(w - 4, 0):.1f} a4,4 0 0 1 4,4 v{h - 8} a4,4 0 0 1 -4,4 h-{max(w - 4, 0):.1f} z" class="seri"/>'
            f'<text x="{sol - 8}" y="{y + h / 2 + 4}" text-anchor="end" class="etiket">{e(r["_id"])}</text>'
            f'<text x="{sol + w + 6}" y="{y + h / 2 + 4}" class="deger">%{sayi(r["anomali"]["oran"] * 100, 2)}</text></g>')
    yuk = y0 + len(top10) * (h + ara)
    return (f'<svg viewBox="0 0 {G} {yuk}" role="img" aria-label="En çok anomali veren 10 sensör, anomali oranı">'
            f'<line x1="{sol}" y1="0" x2="{sol}" y2="{yuk}" class="eksen"/>{"".join(parca)}</svg>')


def isi_haritasi(bolge):
    bolgeler = sorted({r["bolge"] for r in bolge})
    deg = {(r["bolge"], r["saat"]): r for r in bolge}
    vs = [r["ort_sicaklik"] for r in bolge]
    a, b = min(vs), max(vs)
    sol, ust, hw, hh, bos = 92, 18, 19, 22, 2
    parca = []
    for j, bl in enumerate(bolgeler):
        y = ust + j * hh
        parca.append(f'<text x="{sol - 8}" y="{y + hh / 2 + 4}" text-anchor="end" class="etiket">{e(bl)}</text>')
        for s in range(24):
            r = deg.get((bl, s))
            if not r:
                continue
            k = MAVI[min(len(MAVI) - 1, int((r["ort_sicaklik"] - a) / (b - a + 1e-9) * len(MAVI)))]
            ipucu = f'{bl}, {s:02d}:00 (TR): {sayi(r["ort_sicaklik"], 2)} °C · titreşim {sayi(r["ort_titresim"], 4)} · {sayi(r["olay"])} olay'
            parca.append(f'<rect x="{sol + s * hw}" y="{y}" width="{hw - bos}" height="{hh - bos}" rx="2" fill="{k}" class="hucre">'
                         f'<title>{e(ipucu)}</title></rect>')
    for s in range(0, 24, 3):
        parca.append(f'<text x="{sol + s * hw + hw / 2}" y="{ust - 6}" text-anchor="middle" class="eksen-yazi">{s:02d}</text>')
    G = sol + 24 * hw + 8
    yuk = ust + len(bolgeler) * hh + 34
    lw = 24 * hw
    parca.append(f'<defs><linearGradient id="og">{"".join(f"<stop offset=\"{i / (len(MAVI) - 1):.3f}\" stop-color=\"{c}\"/>" for i, c in enumerate(MAVI))}</linearGradient></defs>'
                 f'<rect x="{sol}" y="{yuk - 22}" width="{lw}" height="8" rx="2" fill="url(#og)"/>'
                 f'<text x="{sol}" y="{yuk - 2}" class="eksen-yazi">{sayi(a, 1)} °C</text>'
                 f'<text x="{sol + lw}" y="{yuk - 2}" text-anchor="end" class="eksen-yazi">{sayi(b, 1)} °C</text>')
    return f'<svg viewBox="0 0 {G} {yuk}" role="img" aria-label="Bölge × Türkiye saati ortalama sıcaklık ısı haritası">{"".join(parca)}</svg>'


def cizgi(son24, secili):
    G, H, sol, sag, ust, alt = 1180, 230, 44, 12, 12, 28
    if not son24:
        return "<p>veri yok</p>"
    vs = [r["sicaklik"]["ort"] for r in son24]
    a, b = min(vs) - 0.5, max(vs) + 0.5
    x = lambda i: sol + (G - sol - sag) * i / max(len(son24) - 1, 1)
    y = lambda v: ust + (H - ust - alt) * (1 - (v - a) / (b - a))
    yol = " ".join(f'{"M" if i == 0 else "L"}{x(i):.1f},{y(v):.1f}' for i, v in enumerate(vs))
    parca = []
    for t in range(4):
        v = a + (b - a) * t / 3
        parca.append(f'<line x1="{sol}" x2="{G - sag}" y1="{y(v):.1f}" y2="{y(v):.1f}" class="izgara"/>'
                     f'<text x="{sol - 6}" y="{y(v) + 4:.1f}" text-anchor="end" class="eksen-yazi">{sayi(v, 1)}</text>')
    for i, r in enumerate(son24):
        tr = r["saat"].astimezone(TR)
        if i % 4 == 0:
            parca.append(f'<text x="{x(i):.1f}" y="{H - 8}" text-anchor="middle" class="eksen-yazi">{tr:%H}:00</text>')
        ipucu = (f'{tr:%d.%m %H}:00 TR · ort. {sayi(r["sicaklik"]["ort"], 2)} °C, en yüksek {sayi(r["sicaklik"]["max"], 2)} °C · '
                 f'{sayi(r["olay"])} olay, {r["anomali"]} anomali')
        anom = r["anomali"] > 0
        parca.append(f'<g class="isaret"><title>{e(ipucu)}</title>'
                     f'<rect x="{x(i) - 10:.1f}" y="{ust}" width="20" height="{H - ust - alt}" fill="transparent"/>'
                     f'<circle cx="{x(i):.1f}" cy="{y(r["sicaklik"]["ort"]):.1f}" r="{5 if anom else 4}" '
                     f'class="{"nokta-anom" if anom else "nokta"}"/></g>')
    return (f'<svg viewBox="0 0 {G} {H}" role="img" aria-label="{e(secili)} son 24 saat ortalama sıcaklık">'
            f'{"".join(parca[:8])}<path d="{yol}" class="cizgi"/>{"".join(parca[8:])}</svg>')


def uret(db, aralik):
    t0 = time.perf_counter()
    sensorler, son_veri, top10, susan, bolge, secili, son24 = veri_oku(db)
    t_sorgu = (time.perf_counter() - t0) * 1000
    olay = sum(s["anomali"]["olay"] for s in sensorler)
    anom = sum(s["anomali"]["sayi"] for s in sensorler)
    simdi = datetime.now(TR)
    yenile = f'<meta http-equiv="refresh" content="{aralik}">' if aralik else ""
    tablo = "".join(f'<tr><td>{i + 1}</td><td>{e(r["_id"])}</td><td>{e(r["model"])}</td><td>{e(r["bolge"])}</td>'
                    f'<td class="sag">{sayi(r["anomali"]["sayi"])}</td><td class="sag">{sayi(r["anomali"]["olay"])}</td>'
                    f'<td class="sag">%{sayi(r["anomali"]["oran"] * 100, 2)}</td></tr>' for i, r in enumerate(top10))
    sayfa = f"""<!DOCTYPE html>
<html lang="tr"><head><meta charset="utf-8">{yenile}
<title>Sensör izleme panosu · B221210068</title>
<style>
.viz-root{{color-scheme:light;--surface-1:#ffffff;--surface-2:#f5f5f4;--text-primary:#191919;--text-secondary:#666666;
--cizgi:#dedede;--series-1:#257de0;--kritik:#dc3c3d;--iyi:#0aac23}}
@media (prefers-color-scheme:dark){{.viz-root{{color-scheme:dark;--surface-1:#191919;--surface-2:#222222;--text-primary:#efefef;
--text-secondary:#9c9c9c;--cizgi:#383838;--series-1:#338ced}}}}
body{{margin:0}} .viz-root{{background:var(--surface-2);color:var(--text-primary);font:14px/1.4 system-ui,"Segoe UI",sans-serif;
padding:20px;min-height:100vh;box-sizing:border-box}}
h1{{font-size:20px;margin:0 0 2px}} .ust{{color:var(--text-secondary);margin-bottom:16px;font-size:13px}}
.kutular{{display:grid;grid-template-columns:repeat(4,1fr);gap:12px;margin-bottom:12px}}
.kutu,.panel{{background:var(--surface-1);border-radius:8px;padding:14px 16px;box-shadow:0 0 0 1px var(--cizgi)}}
.kb{{color:var(--text-secondary);font-size:12px}} .kd{{font-size:26px;font-weight:600;margin:2px 0}} .ka{{color:var(--text-secondary);font-size:12px}}
.rozet{{font-size:12px;font-weight:600;margin-left:10px;padding:2px 8px;border-radius:10px;vertical-align:middle;color:#fff}}
.rozet.iyi{{background:var(--iyi)}} .rozet.kritik{{background:var(--kritik)}}
.izgarac{{display:grid;grid-template-columns:1fr 1fr;gap:12px}}
.panel h2{{font-size:15px;margin:0 0 2px}} .panel .not{{color:var(--text-secondary);font-size:12px;margin:0 0 8px}}
svg{{width:100%;height:auto;display:block}} .seri{{fill:var(--series-1)}} .cizgi{{fill:none;stroke:var(--series-1);stroke-width:2}}
.nokta{{fill:var(--series-1);stroke:var(--surface-1);stroke-width:2}} .nokta-anom{{fill:var(--kritik);stroke:var(--surface-1);stroke-width:2}}
.etiket,.deger{{fill:var(--text-primary);font-size:12px}} .eksen-yazi{{fill:var(--text-secondary);font-size:11px}}
.eksen{{stroke:var(--text-secondary);stroke-width:1}} .izgara{{stroke:var(--cizgi);stroke-width:1}}
.isaret:hover .seri,.hucre:hover{{opacity:.8}} .isaret:hover circle{{r:6}}
details{{margin-top:8px;font-size:12px}} table{{border-collapse:collapse;width:100%}} td,th{{padding:3px 6px;border-bottom:1px solid var(--cizgi);text-align:left}}
.sag{{text-align:right}} .alt{{color:var(--text-secondary);font-size:12px;margin-top:12px}}
</style></head>
<body><div class="viz-root">
<h1>Sensör izleme panosu</h1>
<div class="ust">Kaynak: MongoDB <code>bsm461</code> (servis deposu, Z6) · son veri {son_veri.astimezone(TR):%d.%m.%Y %H:%M} TR ·
pano üretildi {simdi:%d.%m.%Y %H:%M:%S} · {"her " + str(aralik) + " s'de yenilenir" if aralik else "tek seferlik"} · sorgular {sayi(t_sorgu, 1)} ms</div>
<div class="kutular">
{kutu("Sensör", sayi(len(sensorler)), "7 bölge, 5 model")}
{kutu("Anomali oranı (3σ)", "%" + sayi(anom / olay * 100, 2), f"{sayi(anom)} / {sayi(olay)} olay, 14 gün")}
{kutu(f"Susan sensör (> {SUSMA_DK} dk)", sayi(len(susan)), "son görülme, son veriye göre", "uyari" if susan else "iyi")}
{kutu("En yüksek anomali oranı", "%" + sayi(top10[0]["anomali"]["oran"] * 100, 2), f'{top10[0]["_id"]} · {top10[0]["model"]}')}
</div>
<div class="izgarac">
<div class="panel"><h2>En çok anomali veren 10 sensör</h2><p class="not">Anomali oranı, %; sensörün kendi ortalamasından 3σ uzak ölçüm (T2)</p>
{cubuk_grafik(top10)}
<details><summary>Tablo görünümü</summary><table><tr><th>#</th><th>sensör</th><th>model</th><th>bölge</th><th class="sag">anomali</th><th class="sag">olay</th><th class="sag">oran</th></tr>{tablo}</table></details></div>
<div class="panel"><h2>Bölge × günün saati: ortalama sıcaklık</h2><p class="not">°C, Türkiye saati, 14 günün ortalaması (T1)</p>
{isi_haritasi(bolge)}</div>
<div class="panel" style="grid-column:1/-1"><h2>{e(secili)} · son 24 saat, saatlik ortalama sıcaklık</h2>
<p class="not">°C, Türkiye saati; kırmızı nokta = o saatte en az 1 anomali (S2, en yüksek oranlı sensör)</p>{cizgi(son24, secili)}</div>
</div>
<div class="alt">is/pano.py · B221210068 · veri: toplu iş (Delta → MongoDB); akış katmanı bağlanınca "son görülme" canlı güncellenir</div>
</div></body></html>
"""
    os.makedirs(os.path.dirname(CIKIS), exist_ok=True)
    with open(CIKIS + ".tmp", "w", encoding="utf-8") as f:
        f.write(sayfa)
    os.replace(CIKIS + ".tmp", CIKIS)          # yarım dosya okunmasın: önce geçici, sonra tek adımda değiştir
    return t_sorgu, (time.perf_counter() - t0) * 1000


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--aralik", type=int, default=10, help="yenileme aralığı, s (0 = yenileme yok)")
    ap.add_argument("--tur", type=int, default=1, help="kaç kez üretilsin (0 = durdurulana kadar)")
    ap.add_argument("--olc", action="store_true", help="üretim sürelerini kanit/olcumler.csv'ye yaz")
    a = ap.parse_args()
    db = MongoClient(os.environ.get("MONGO_ADRES", "mongodb://mongo:27017"), tz_aware=True).bsm461
    sureler, i = [], 0
    while a.tur == 0 or i < a.tur:
        ts, tt = uret(db, a.aralik)
        sureler.append(tt)
        print(f"{datetime.now(TR):%H:%M:%S} pano üretildi: sorgular {ts:.1f} ms, toplam {tt:.1f} ms → analiz/pano.html")
        i += 1
        if a.tur == 0 or i < a.tur:
            time.sleep(a.aralik)
    if a.olc:
        ort = sorted(sureler)[len(sureler) // 2]
        with open(os.path.join(KOK, "kanit", "olcumler.csv"), "a", newline="", encoding="utf-8") as f:
            csv.writer(f).writerow([datetime.now(TR).strftime("%Y-%m-%d %H:%M:%S"), "12", "Z9",
                                    "pano üretim süresi (MongoDB sorguları + HTML)", round(ort, 3), "ms", len(sureler),
                                    ";".join(f"{x:.3f}" for x in sureler), MAKINE, "is/pano.py",
                                    f"ortanca; yenileme aralığı {a.aralik} s"])
