# -*- coding: utf-8 -*-
"""Rapor 5.2 · Z4 — küçük dosya sorununun 1095 günlük ölçekte hesabı (yalnızca standart kütüphane).

    python -I analiz/a6_kucuk_dosya.py        → kanit/a6-kucuk-dosya.txt

Girdi: kanit/z1-olcek.txt'teki "Toplam Parquet zstd … TiB" (1×, 1095 gün). Varsayımlar aşağıda yazılı; sonuçlar hesaptır.
"""
import re
import sys
from pathlib import Path

sys.stdout.reconfigure(encoding="utf-8")  # Windows'ta çıktı yönlendirilince cp1254 "≈" yazamıyor

KOK = Path(__file__).resolve().parent.parent
z1 = (KOK / "kanit/z1-olcek.txt").read_text(encoding="utf-8")
tib = float(re.search(r"Toplam Parquet zstd\s+([\d.,]+)\s+TiB", z1).group(1).replace(".", "").replace(",", "."))

GUN = 1095
HEDEF_MIB = 128          # birleştirilmiş dosya boyu (Spark'ın varsayılan okuma bölümü 128 MiB)
TETIK_S = 10             # akış işinin tetik aralığı (akis_hatti.py)
BOLUM = 12               # örnek bölüm sayısı (Adım 7 adaylarından en büyüğü)
LISTE = 1000             # S3 ListObjectsV2 bir istekte en çok 1.000 anahtar döndürür

gun_gib = tib * 1024 / GUN
birlesik_gun = gun_gib * 1024 / HEDEF_MIB
yigin_gun = 86400 // TETIK_S * BOLUM
yigin_ort_mib = gun_gib * 1024 / yigin_gun


def tr(x, h=0):
    s = f"{x:,.{h}f}"
    return s.replace(",", "§").replace(".", ",").replace("§", ".")


satir = [
    "# analiz/a6_kucuk_dosya.py · küçük dosya hesabı (hesap, ölçüm değil)",
    f"girdi: 1095 günde Parquet zstd {tr(tib, 2)} TiB (kanit/z1-olcek.txt)",
    f"günlük Parquet                         : {tr(gun_gib, 2)} GiB",
    f"(1) {HEDEF_MIB} MiB'a birleştirilmiş: günde {tr(birlesik_gun, 1)} ≈ {tr(round(birlesik_gun))} dosya · {GUN} günde "
    f"{tr(birlesik_gun * GUN)} ≈ {tr(round(birlesik_gun * GUN / 1000))} bin dosya",
    f"(2) akış işi her {TETIK_S} s'lik yığında bölüm başına 1 dosya, {BOLUM} bölüm: günde {tr(86400 // TETIK_S)} × {BOLUM} = "
    f"{tr(yigin_gun)} dosya · ortalama {tr(yigin_ort_mib, 2)} MiB · {GUN} günde {tr(yigin_gun * GUN)} ≈ {tr(yigin_gun * GUN / 1e6, 1)} milyon dosya",
    f"(2) ÷ (1) = {tr(yigin_gun / round(birlesik_gun), 1)} ≈ {tr(round(yigin_gun / round(birlesik_gun), -1))} kat",
    f"tabloyu listelemek: (1) {tr(birlesik_gun * GUN / LISTE)} · (2) {tr(yigin_gun * GUN / LISTE)} ≈ {tr(round(yigin_gun * GUN / LISTE, -2))} istek "
    f"(istek başına {tr(LISTE)} anahtar)",
    f"tek günlük sorgunun açtığı dosya: (1) {tr(round(birlesik_gun))} · (2) {tr(yigin_gun)}",
]
metin = "\n".join(satir) + "\n"
(KOK / "kanit/a6-kucuk-dosya.txt").write_text(metin, encoding="utf-8")
print(metin)
