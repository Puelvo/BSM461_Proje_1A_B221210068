# Rapor sayı denetimi — eşleşmeyen 38 sayının tek tek incelemesi

10 Aralık Per, 03.04 · Reyhan + Claude Code · `python -I analiz/rapor_kontrol.py` → eşleşen 546 · eşleşmeyen 38 (commit 7718f01).

Bu dosya bilerek `rapor/` altında: denetleyici `kanit/*.md` ve `analiz/*.md`'yi kanıt sayar. Buraya yazılan sayılar
denetleyiciyi "eşleşti"ye çevirmez, yalnızca neden eşleşmediklerini açıklar.

**Sonuç: 38 sayının hiçbiri ölçülmemiş bir değer değil; düzeltme gerekmedi.** Her birinin kaynağı aşağıda.

| Rapor satırı | Sayı(lar) | Tür | Dayanak (kontrol edildi) |
|---|---|---|---|
| 18 | 23.59 | teslim saati | Yönerge [1], son teslim 11 Aralık 23.59 |
| 106 | 86.400 | sabit | Bir gündeki saniye; 60.000 × 86.400 = 5.184.000.000 ✓ |
| 122, 134 | 200 · 550 · 5.000 · 125 · 1.250 (MB/s) | ders notu | H1 ders notu §5 tablosu [3]: HDD ~200, SATA SSD ~550, NVMe ~5.000, 1 Gb/s ağ ~125, 10 Gb/s ağ ~1.250 MB/s (PDF'ten okundu) |
| 132 | 69.350.000 · 13.870 · 346.750 · 554.800 · 55.480 · 162.958 | hesap | 69,35 TB ve 814,79 TB `kanit/z1-olcek.txt` satır 19, 21. 69.350.000 ÷ 5.000 = 13.870 s (3,85 sa) ✓ · ÷ 200 = 346.750 s (4,01 gün) ✓ · ÷ 125 = 554.800 s (6,42 gün) ✓ · ÷ 1.250 = 55.480 s (15,41 sa) ✓ · 814.790.000 ÷ 5.000 = 162.958 s (1,89 gün) ✓ |
| 134 | (aynı hız referansları) | hesap | 68,40 ÷ 125 = %54,7 ✓ · 68,40 ÷ 200 = %34,2 ✓ · 684 < 1.250 ✓ · 6.840 > 5.000 ✓ |
| 136 | 744 | z1 değeri, yuvarlanmış | `z1-olcek.txt` satır 17: 744,10 GB/gün. "3-5×" H1 ders notu §3 [3] ("1 GB CSV bellekte 3–5 GB") ✓ |
| 151 | 6,8 | hesap | 100 × 68,4 MB/s = 6.840 MB/s ≈ 6,8 GB/s (`z1-olcek.txt` 100×: 6.523,13 MiB/s = 6.840 MB/s) ✓ |
| 170 | 0,09 | iki ölçümün farkı | `olcumler.csv`: zstd 34,9556 − gzip 34,866 = 0,0896 MiB ✓ (snappy 40,2583 ÷ 34,9556 = 1,152 → "%15 büyük" ✓) |
| 385 | 3,7 · 8,6 | iki zaman damgasının farkı | `kanit/adim3-ornek-olaylar.txt` 20 mesaj: 20:55:02 damgasından geride 6 mesaj, 20:51:22 (3,67 dk) … 20:46:29 (8,55 dk) ✓ |
| 456 | 22.40 | not saati | `EKIP_NOTLARI.md` "9 Aralık Çar · 22.40 — Reyhan → Ozan" notu var ve atıf yapılan "koşu öncesi geç olayların düştüğü pencereler" uyarısını içeriyor ✓ |
| 521, 523 | 2020 | veri değeri | `analiz/sonuc_t2_sensor_anomali.csv` satır 2: `sensor-069,…,Güneydoğu,TX-200,2020` ✓ |
| 157, 173, 186, 188, 288, 355, 426, 473 | 5.1 · 5.2 · 5.3 · 9.2 · 10.4 | bölüm numarası | Sayı değil, rapor içi atıf |

## Denetleyicinin kapsamadığı

- `rapor_kontrol.py` yalnızca ≥3 anlamlı haneli ya da ondalıklı sayıları denetler. "2 bölüm", "%15", "16 görev" gibi kısa
  sayılar denetlenmez; bunlar elle okunmalı (Furkan, Adım 16.5).
- Eşleşme "bu değer kanıtın bir yerinde var" demektir, doğru bağlamda olduğunu göstermez. Rastgele örnek okuması yine gerekir.
- 10 Aralık'taki sıfırdan çalıştırmada (`rapor/eksikler.md` satır 17) sayımlar birebir tekrarlandı; süreler oynadığı için
  rapordaki süreler ana makinedeki ilk ölçümlerdir, yeniden ölçülmedi.
