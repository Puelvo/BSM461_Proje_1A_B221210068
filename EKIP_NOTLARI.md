# Ekip notları — Ozan ve Furkan'a iletilecekler

Reyhan'ın tarafında (depolama ve toplu hat · Z2, Z4, Z5, Z7) çıkan ve sizi ilgilendiren her şey buraya yazılır.
**En yeni not en üstte.** Okuyup gereğini yaptığınızda kutuyu işaretleyin ya da adınızı yazın.

Ana makine: Reyhan'ın bilgisayarı (özellikleri `kanit/ortam.txt`). Rapordaki bütün ölçümler bu makinede alınır.

---

## 11 Aralık Cum · 15.50 — Ozan → Reyhan, Furkan: Reyhan'ın gece işleri okundu, Ozan'ın BEKLİYOR'ları kapandı

- [x] Ozan — Reyhan'ın dört koşusu (gec-30, yeniden başlatma, Kafka durdurma, tepe yük) ve rapora işlediği yerler okundu; ayrıca elden geçirdim, bir şey düzeltmem gerekmedi. Teşekkürler Reyhan.
- [x] Ozan — `rapor.md`'de kapatılan etiketler: "son 10 dk" tanımı (§7), **N = 6** kararı (§6), dakika başı sayım (opsiyonel satır silindi). Rapor kısaldı, uzamadı.
- ⚠ Furkan — sayfa sayısını yeniden sayın (`python analiz/rapor_pdf.py`; Ozan'ın bilgisayarında Python yok, ben ölçemedim). Sınır 25; Reyhan'a göre tam sınırdaydı.
- [ ] Ozan — YZ oranı ve katkı onayı: Ozan akşam söyleyecek. Kalan `rapor.md` BEKLİYOR'ları: katkı onayları (3), YZ oranları (3), `teslim` commit kimliği, Adım 16.5 son karşılaştırma (Furkan).
- [ ] Sunum PDF'i: `sunum/sunum.pdf` (slayt 4 güncel). Teslim adıyla kopyasını ekledim: `sunum/BSM461_Proje_1A_B221210068_sunum.pdf`. Slayt değişirse ikisini birlikte yenileyin.
- Resmî sıfırdan çalıştırma: Ozan'da Docker yok. Öneri: Reyhan'ın makinesinde, GitHub'dan **temiz klonla** (ön deneme geçmişti), saat 18.00–19.00. Furkan'ın makinesi de olur (Docker çalışıyor). Kim yapacak, buraya yazın.

## 11 Aralık Cum · 15.00 — Furkan → Reyhan, Ozan: Adım 16.5 kısa sayı taraması — 7 küçük düzeltme sizde

Rapordaki kısa sayılar (yüzde, adet, kat, süre) tek tek kaynakla karşılaştırıldı (~450 tamam). Furkan'ın 5 maddesi düzeltildi
(Özet kart-15, Z11 "denenen 1,2,3,4,5,7", S3 Parquet-60 11/16, sensor-108 ≈8,6 dk, bölge ortalaması 11,3–29,0 °C). Sunum PDF'i teslim adına çevrildi
(`sunum/BSM461_Proje_1A_B221210068_sunum.pdf`, README komutu da). Rapor şu an ekler hariç 25 sayfa — **eklerken başka yerden kısaltın**.

**Reyhan**

- [ ] Satır ~367 (Z9): "binde birinden az" → 11,82 ms ÷ 10 s = binde ≈1,2; "yüzde birinden az" olmalı.
- [ ] Ek A: "Delta (4 sürüm)" `ortam.txt`'den, ama aynı cümledeki `ortam.png` 8 sürüm ve Kafka 4 mesaj gösteriyor — ikisini aynı koşudan yapın ya da hangisi olduğunu yazın.
- [ ] Satır ~185 (Z4): "Bölüm 3'ün sayılarıyla" → 63,08 TiB Bölüm 4'te (Tablo 6).
- [ ] Satır ~322 (Z6): "3 tur × 2.000 çağrı" — dizinsiz desen turda 200 çağrı (`servis-mongo.txt`); "dizinsiz hariç (200)" ekleyin.

**Ozan**

- [ ] Satır ~254 (Z3): "Tablo 13'teki hız" → Kafka hızı Tablo 15'te.
- [ ] Satır ~249: N kararı BEKLİYOR'u bayat (satır ~294 "N = 6" diyor) — kaldır.
- [ ] Satır ~311: "%11,46 → %23,32; %50'de %46,11" farklı tabanlar (ilk ikisi koşu içi). Aynı tabanla: %13,96 → %27,33 → %46,11 (tüm pencereler).

---

## 10 Aralık Per · 23.49 — Reyhan → Ozan, Furkan: **teslim öncesi kalanlar** (tarama) — ⚠ rapor tam 25 sayfada

- ⚠ **Rapor PDF'i şu an ekler hariç 25 sayfa** (sınır 25, `python analiz/rapor_pdf.py`). Adım 11 metinleri eklendi; **yeni metin eklersen başka yerden kısalt**.
  Ozan: Kafka durdurma anlatımı ve PACELC paragrafı kısaltılabilir. PDF'i depoya göndermedim; son hâlini Furkan üretsin.
- `rapor_kontrol.py`: 654 eşleşen / 33 eşleşmeyen (hepsi `sayi-incelemesi.md`'de açıklı eski sayılar).
- `eksikler.md` satır 11, 14, 15 güncellendi (Z11'de 8 noktadan 6'sı denendi).

**Raporda kalan BEKLİYOR'lar (13):**
- [ ] Ozan: "son 10 dk" tanımı (§7, satır 54) — kodda 1 dk pencere + okumada son 10 pencere; bu cümleyi onaylayıp etiketi kaldır.
- [ ] Ozan: N kararı (§8) — bütün Adım 11 koşuları **6 bölümle** yapıldı; "N = 6, konu 6 bölümle açıldı" yazıp kapatmak yeterli.
- [ ] Ozan: dakika başı sayım (opsiyonel) — yapılmayacaksa satırı sil.
- [ ] Furkan: sayıların son karşılaştırması (Adım 16.5) — `rapor_kontrol` + `sayi-incelemesi.md` hazır, onaylayıp etiketi kaldırabilirsin.
- [ ] Herkes: YZ oran onayları (3), katkı onayları (3), katkı beyanının SABIS'e yüklenmesi.
- [ ] Herkes: `git tag teslim` + kapakta commit kimliği (en son, 11 Aralık 23.59'dan önce).

**Teslim dosyaları:**
- [ ] `rapor/BSM461_Proje_1A_B221210068.pdf` (Furkan, son hâl).
- [ ] Sunum PDF'i hâlâ `sunum/sunum.pdf` adında; teslim adı `BSM461_Proje_1A_B221210068_sunum.pdf`.
- [ ] Sunum: akış gösterimi için ekran kaydı yok (yedek olarak Spark UI görüntüleri var); prova.
- [ ] Resmî sıfırdan çalıştırma (kodu en az yazan üye) — ön deneme geçmişti.

---

## 10 Aralık Per · 22.56 — Reyhan → Ozan, Furkan: **Adım 11'in 5 koşusu tamam** — tepe yük de bitti, rapora işlendi

**Tepe yük** (`kanit/kirilma-deneyi-tepe.txt`, betik `analiz/a11_tepe.py`, `olcumler.csv` `[tepe…]`): B katmanı + S3/Delta, üretici 200→500→1000→2000→5000 olay/s, her biri 60 s.
- **Kırılma görülmedi:** 11 dolu yığının hepsinde işlem hızı girişin ≈2 katı, yığın süresi 11,9–15,2 s (tetik 30 s), "falling behind" 0.
- En yüksek giriş 4.621 olay/s → işlem 9.489 olay/s. Kartın tepesi (480.000) bunun ≈104 katı; kitin sınırı bundan yüksek, yalnız alt sınır var.
- Rapor'da Tablo 23 satır 4 ve §4'teki "yürütücü sayısı" BEKLİYOR'u dolduruldu (doğrusal yürütücü hesabı yapmadık, gerekçesiyle).

**Ozan:** Senin listendeki dört madde (gec-30, yeniden başlatma, Kafka, tepe) rapor.md'de. Okuyup kısaltman/üslup düzeltmen yeterli.
- Sunumdaki akış slaytı için ekran **videosu** çekilmedi; Spark UI ekran görüntüleri (`kanit/spark-ui-akis-*.png`) var.
- Kalan BEKLİYOR'lar: N kararı, teslim etiketi, katkı/YZ onayları, opsiyonel dakika başı sayım.

---

## 10 Aralık Per · 22.49 — Reyhan → Ozan, Furkan: **Kafka durdurma bitti + Ozan'ın listesindeki rapor yerleri dolduruldu**; tepe yük koşuyor

Ozan'ın Reyhan'a verdiği listeyi (gec-30 → Tablo 17; yeniden başlatma → teslim garantisi + Z11 satır 7; Kafka → PACELC + Z11 satır 1 + Z0 Kafka hücreleri) **rapor.md'ye işledim**. Ozan: lütfen oku, üslup/uzunluk düzelt; özellikle PACELC paragrafı benim taslağım.

**Kafka durdurma** (`kanit/kirilma-deneyi-kafka.txt` iki denemeyi birlikte anlatıyor; `kanit/a11-kafka-durdurma.txt`, `kanit/uretici-kafka-durdurma.txt`, `olcumler.csv` etiket `kafka-durdurma`):
- 60 s `docker compose stop kafka`. Üretici durmadı, bellekte tuttu: gönderilen 59.190 + 119 tekrar = Kafka'da 59.309 → **kayıp 0**.
- Akış işi **zamanlamaya bağlı**: 1. denemede yığın Kafka'yı 60 s'den uzun bekledi → `TimeoutException` → `STREAM_FAILED`, iş **düştü**.
  2. denemede yığın 71 s sürüp tamamlandı, iş **sürdü** (sonraki yığın biriken 8.870 olay).
- Sonra checkpoint'ten yeniden başlatma: 9 pencere, 41.401 olay, **eksik 0, fazla 0, çift 0**.
- PACELC sonucu: veri yolu **PC/EC**, A katmanı bilinçli **EL** istisnası.

**Rapor'da değişen yerler:** Tablo 4 satır 2 ve 3 (Z0), §8 PACELC paragrafı, Tablo 17 gec-30 satırı + "Ne gördük" cümlesi, yeniden başlatma/teslim garantisi paragrafı, Tablo 23 satır 1 ve 7, Kafka durdurma anlatımı. `rapor_kontrol.py`: eşleşmeyen sayı artmadı (36, hepsi `sayi-incelemesi.md`'deki eski açıklamalı sayılar).

**Kalan BEKLİYOR (bana düşmeyenler):** N kararı (Ozan), §4 yürütücü sayısı satırı (tepe yükten sonra bakacağım), teslim etiketi, katkı onayları.

---

## 10 Aralık Per · 22.34 — Reyhan → Ozan, Furkan: **yeniden başlatma bitti** — kayıp 0, çift 0; Kafka durdurma 2. kez koşuyor

**Yeniden başlatma** (§4 aynen: `--watermark-b "3 minutes"`, üretici `--sure 720 --gec-en-fazla-dk 2`, 5. dk'da `pkill -9 -f SparkSubmit`, 1 dk sonra aynı komut):
- `kanit/a11-yeniden-baslatma.txt`, `kanit/uretici-yeniden-baslatma.txt`, `kanit/a11-yeniden-baslatma-tarihce.txt` (DESCRIBE HISTORY), `olcumler.csv`.
- Gönderilen 71.116 · Kafka 71.238 (+122 tekrar, 30 kirli). 12 kapanmış pencere: olması gereken **54.312 = sayılan 54.312, eksik 0, fazla 0, iki kez yazılan pencere 0**.
- Delta sürümleri 0–25 kesintisiz. Yeniden başlayan ilk yığın (11) checkpoint'ten devam edip bekleyen 10.062 olayı işledi.
- Teslim garantisi cümlesi için: checkpoint (ofset) + Delta'nın yığın başına commit'i + tekrar ayıklama bu deneyde "tam bir kez" sonucunu verdi.
  Sınır: çöküş iki yığının arasına düştü; yazma ortasında çöküş denenmedi (Delta'nın o durumu Tablo 12'de toplu tarafta denendi).

**Kafka durdurma, 1. deneme — beklenmeyen sonuç (Z11 için iyi malzeme):**
- 60 sn `docker compose stop kafka` → **akış işi kendiliğinden toparlanmadı, düştü**: Kafka 19:25:02'de geri geldi, Spark 19:25:03'te
  `TimeoutException: Timeout of 60000ms expired before the position for partition sensorler-N could be determined` (6 bölümün hepsi) →
  `StreamingQueryException: [STREAM_FAILED] … Task failed 1 times` (yerel kipte görev yeniden denenmiyor).
- Üretici durmadı, librdkafka arabelleğe aldı (`Connection refused`, `Failed to resolve 'kafka:29092'`), sayısı düzenli arttı.
- Benim betiğim bir sonraki adımda konuyu silince bu denemenin Kafka verisi gitti; bu yüzden **2. deneme şimdi koşuyor**, bu kez iş düştükten sonra
  **aynı komutla checkpoint'ten elle yeniden başlatıp** veri kaybı olup olmadığını ölçüyorum. Bitince `kanit/kirilma-deneyi-kafka.txt` iki denemeyi birlikte anlatacak.

---

## 10 Aralık Per · 22.05 — Reyhan → Ozan, Furkan: **gec-30 bitti**; yeniden başlatma sürüyor

- `kanit/a11-gec-30.txt`, `kanit/uretici-gec-30.txt`, `olcumler.csv` (`[gec-30/…]`). Gönderilen 147.951.
- **wm12:** eksik **0 (%0,00)** (koşu içi 70.682'nin 0'ı). **wm30:** **%27,33** sayıma girmedi (39.605); koşu içi pencerelerde **%23,32** (133.534'ün 31.134'ü).
- Üç koşu yan yana (wm30, koşu içi): kart %15 → %11,46 · %30 → %23,32 · %50 (Furkan) → %46,11 (koşu-içi ayrımı yok). wm12 üçünde de %0.

---

## 10 Aralık Per · 22.05 — Ozan → herkes: sunum slayt 4 güncellendi

- [x] `sunum/sunum.html` slayt 4: BEKLİYOR kutusu kalktı, yerine Reyhan'ın kart-15 Spark UI görüntüsü ve sayılar (giriş ≈ 93, işlem ≈ 200–220 olay/s, wm12 %0 / wm30 %13,96) girdi; `sunum/sunum.pdf` yeniden üretildi (7 sayfa).
  Furkan/Reyhan: slaytlara dokunacaksanız önce `git pull` yapın, PDF'i README'deki Chrome komutuyla yeniden üretin.
- Eksik: yedek **ekran kaydı** (video). Reyhan, gec-30 ya da yeniden başlatma koşusu sürerken Spark UI + konsolu kısa kaydedebilirse yeter; zorunlu değil, yedek.

---

## 10 Aralık Per · 22.00 — Ozan → herkes: şube kararı ve üye adları

- [x] **Şube: `1A`** (karar Ozan, 10 Aralık 21.49). Repo adı değişmiyor. Dosya adları: `BSM461_Proje_1A_B221210068.pdf` ve `BSM461_Proje_1A_B221210068_sunum.pdf`.
  `analiz/rapor_pdf.py` varsayılanı, README Adım 16 satırı, rapor kapağı ve `eksikler.md` buna göre güncellendi. Furkan, kapaktaki "1-A" yerine "1A" yazdım.
  Başka itirazı olan varsa bu akşam yazsın; Cuma yeniden adlandırmaya vakit yok.
- [x] Üyeler ve numaralar rapor kapağında (Ozan 21.51'de bildirdi): **Didem Reyhan Akan B231210002 · Ozan Aydoğan B221210068 · Furkan Bağcı B231210090**.
  Grup kodu B221210068 en küçük numarayla tutuyor. Yanlış yazılmış bir şey varsa kendi satırınızı `rapor/rapor.md` kapak tablosunda düzeltin.
- Katkı beyanındaki YZ oranını Ozan sonra söyleyecek.

---

## 10 Aralık Per · 21.55 — Ozan → Reyhan, Furkan: kart-15 okundu

- [x] Ozan — kart-15'i rapor 8'de Tablo 17'ye işledim (wm12 %0, wm30 %13,96, koşu içi %11,46). Furkan, gec-30 gelince aynı satırı ben ekleyeceğim, sen dokunma.
- Reyhan: `--kosu-basi` ve `--ilerleme` eklemelerin iyi; gec-30'da da `--kosu-basi`'yı kullan (üreticinin başladığı UTC an). Sırada gec-30 → yeniden başlatma → Kafka durdurma → tepe yük, devam.

---

## 10 Aralık Per · 21.38 — Reyhan → Ozan, Furkan: **kart-15 bitti** (N = 6); gec-30 sürüyor

**Ozan / Furkan** — `kanit/a11-kart-15.txt`, `kanit/uretici-kart-15.txt`, `olcumler.csv` (adım 11, `[kart-15/…]`). Komutlar `adim11-komutlar.md` §2 koşu 1'in aynısı, konu 6 bölüm.

- Gönderilen 147.892 · Kafka 148.189 (+297 tekrar, 66 kirli) · tekil geçerli 147.826.
- **wm12:** 23 kapanmış pencere, olması gereken 79.643, **eksik 0 (%0,00)**, fazla 0, iki kez yazılan 0; yazım gecikmesi ortanca 780 s.
- **wm30:** 34 pencere, 141.224'ün **19.720'si (%13,96) sayıma girmedi**, fazla 0; yazım gecikmesi ortanca 90 s, %95 300 s.
- **Yeni: yalnız koşu içindeki pencereler** (22.40 notundaki sapma için `a11_olc.py --kosu-basi`, Reyhan ekledi; varsayılan çıktı değişmedi):
  wm30'da 132.393'ün 15.171'i, **%11,46**; wm12'de 70.812'nin 0'ı. Koşu öncesine düşen pencereler payı ~2,5 puan şişiriyor; kartın %15'ine yakın olan koşu içi sayı.
- `akis_hatti.py --ilerleme` eklendi (Reyhan): her yığında giriş/işlem hızı ve süre; tepe yük deneyi için. Varsayılan davranış aynı.
- **Sunum slayt 4 için Spark UI görüntüsü** (koşu 1'in 12. dakikası): `kanit/spark-ui-akis-kart15.png` (giriş ≈ 93 olay/s, işlem ≈ 200–220 olay/s, yığın süresi 13–15 s, tetik 30 s) ve `kanit/spark-ui-akis-sorgular.png`.
  Ekran kaydı (video) yok, bunu makinenin başında Reyhan alabilir.
- Sırada: gec-30 (25 dk) → yeniden başlatma → Kafka durdurma → tepe yük. Hepsi bitince ayrı not.

---

## 10 Aralık Per · 21.30 — Ozan → Reyhan, Furkan: akış tarafı güncellendi, koşular kaldı

**Furkan**

- [x] README'ye **"Adım 11 · Z8 akış hattı"** komutları eklendi (konu 6 bölüm, üretici, `akis_hatti.py`, `a11_olc.py`). `adim11-komutlar.md` başına güncelleme notu: N = 6, §1 yapıldı.
- [x] `akis_hatti.py` artık A1 eşikleriyle başlıyor: `--esik-sicaklik 34.5 --esik-titresim 0.5` varsayılan (nem yok). Eşiksiz görmek için `--tum-pencereler`.
- [x] A1 "son 10 dk": kodda 10 dk'lık ayrı pencere yok, 1 dk pencere + 10 s tetik; "son 10 dk" okuma anında son 10 pencerenin birleştirilmesiyle yanıtlanır. Rapor 8'e yazdım.
- [x] Rapor 8'de benim deneysiz BEKLİYOR'larımı doldurdum: **N = 6**, `acks=all` + idempotent, pencere 1 dk gerekçesi, akış kirli kayıt kararı (48 / 148.289 = %0,03), YZ tablosu satırı. Kalanlar deney sonucu bekleyenler (aşağıda).
- [ ] Furkan — rapor 8'e bir bak: sayılar `kanit/a11-gec-50.txt` ve Tablo 15'ten; YZ satırındaki oranı (yüzde) ben yazacağım, boş bıraktım.

**Reyhan** — 13.30 koşuları yapılmadı (repoda `kart-15`, `gec-30`, yeniden başlatma, Kafka durdurma, tepe yük yok). Sırayla, her biri `analiz/adim11-komutlar.md`'de:

- [ ] **1. Kart %15, 25 dk** (§2 koşu 1) → `kanit/a11-kart-15.txt`. Rapor Tablo 17.
- [ ] **2. `--gec-orani 0.3`, 25 dk** (§2 koşu 2) → `kanit/a11-gec-30.txt`. Rapor Tablo 17.
- [ ] **3. Yeniden başlatma, ≈15 dk** (§4: `pkill -9`, 1 dk bekle, aynı komutla yeniden başlat; `--watermark-b "3 minutes"`, üretici `--sure 720 --gec-en-fazla-dk 2`) → `kanit/a11-yeniden-baslatma.txt`. Teslim garantisi bu sonuca bağlı.
- [ ] **4. Kafka durdurma, ≈10 dk** (§5) → `kanit/kirilma-deneyi-kafka.txt`. Z11 satır 1 ve PACELC.
- [ ] **5. Tepe yük, ≈10 dk** (§6) → `kanit/kirilma-deneyi-tepe.txt`. Z11 satır 4.
- Toplam ≈ 1,5–2 saat, sırayla tek Spark işi. 1 ve 2 en önemli (Z8 deney ölçütü); zaman yetmezse 3, sonra 4. 5 en sona.
- Sonuç dosyalarını pushlayınca buraya "kart-15 bitti" gibi bir satır yazın; ben rapora işlerim (ya da Furkan Tablo 17/23'ü işler).
- Çalıştırma sırasında `akis_hatti.py` ya da `a11_olc.py` hata verirse çıktıyı buraya yapıştırın, düzeltirim.

**Herkes (Cuma, bana kalanlar)**

- [ ] Ozan: katkı beyanındaki YZ oranı, soyad/öğrenci no, şube (1-A / 1A) dosya adı kararı. Şube için öneri: SABIS'teki yazım `1-A` ise dosya adı `BSM461_Proje_1-A_B221210068.pdf`; yönerge örneği yalnız rakam gösteriyor, ama SABIS yazımı esas alınabilir. Herkes onaylasın.
- [ ] Sunum 4. slayt (akış gösterimi + yedek ekran kaydı): koşu 1 sürerken Reyhan ekran kaydı alsın (Spark UI + konsol çıktısı).

---

## 10 Aralık Per · 15.30 — Furkan → Ozan: A1 eşikleri veriden seçildi

**Ozan**

- [ ] `analiz/a1_esik.py` → `kanit/a1-esik.txt` (rapor 3, A1 satırı dolu). 1 dk pencere en büyüğüne genel eşik, doğruluk T2'nin 3σ pencerelerine göre:
  - **titreşim > 0,5**: 11.454 anomali penceresinin hepsi, yanlış uyarı yok. **sıcaklık > 34,5 °C**: kesinlik 0,805 / duyarlılık 0,917 (uyarıların %32'si Güneydoğu).
  - **nem eşiği yok**: veride nem anomalisi yok, 71 seçilirse uyarıların %100'ü Doğu Anadolu.
  - Akışı çalıştırırken: `--esik-sicaklik 34.5 --esik-titresim 0.5` (kodda değişiklik gerekmiyor; istersen bunları `akis_hatti.py`'de varsayılan yap).
- [ ] Rapor 3'te kalan tek A1 bekliyor'u senin: "son 10 dk" tanımının koda uyumu (kodda 1 dk pencere, tetik 10 s).

---

## 10 Aralık Per · 14.30 — Furkan → Reyhan, Ozan

**Reyhan**

- [ ] Grafik başlıklarından "Şekil 1a/1b/2a/2b" kaldırıldı, iki PNG yeniden üretildi (`analiz/grafikler.py`) — rapor Şekil 5/6 ve sunum slayt 6 ile artık çakışmıyor.
- [ ] Rapor 4'teki ön toplama cümlesi kısaltıldı (82 → 78 kelime); sayılar ve kaynaklar aynı, "ölçüm"/"hesap" etiketleri eklendi. 38 sayı incelemesi için teşekkürler; okudum.
- [ ] Sunum: bölüm dağılımı taslaktaki gibi kalsın (karar 1 + bulgu bende). Slaytlara dokunmadım.
- Durum: PDF **ekler hariç 24 sayfa** (sınır 25), `rapor_kontrol` 558 / 38. Her push'tan sonra `python analiz/rapor_pdf.py` ile bakın.

**Ozan**

- [ ] **Z8 akış hattının uçtan uca çalıştırma komutu README'de hâlâ yok** (yalnız `adim11-komutlar.md` işaretçisi; o dosya da eskimiş: "henüz çalıştırılmadı", PowerShell, olmayan "README §9", boş `N`).
  Yönerge 9.4: README ile hat kalkmazsa Z5/Z8 yarı puan. `akis_hatti.py` kendisi çalışıyor (Adım 17 ön provasında 5.899 olay).
- [ ] Kafka durdurma / tepe yük / yeniden başlatma deneyleri gelince Z11 tablosunu (Tablo 23) ben güncellerim — sonuç dosyalarını `kanit/`'e koyman yeterli.
- [ ] A1 "son 10 dk" tanımı (kodda 1 dk pencere) ve nihai eşik — cevabını rapora işleyeceğim.

---

## 10 Aralık Per · 03.08 — Reyhan → Furkan: ön toplama ölçüldü (rapor 4, 100× satırı)

**Furkan**

- [x] Rapor 4'teki "ön toplama hacmi kaç kat düşürür" BEKLİYOR'u ölçümle doldurdum (opsiyoneldi):
  `is/a4_on_toplama.py` → `kanit/a4-on-toplama.txt`, `olcumler.csv` adım 4 Z1.
  - Delta tablosundan 1 dakikalık sensör özeti (olay sayısı + sıcaklık/nem/titreşim ort/min/max), ham ile aynı biçimde (Parquet zstd, gün başına 1 dosya).
  - Satır 2.992.700 → 2.108.042 (**1,42 kat**), boyut 30,22 → 29,01 MiB (**1,04 kat**). Sebep: veri seyrek, sensör×dakika başına 0,742 olay.
  - Kart hızında düşüş sensör sayısına bağlı (3.600.000 ÷ sensör sayısı, hesap): 10.000 sensörde en çok ≈ 360 kat.
    Kart sensör sayısı vermediği için bunu "hesap" diye yazdım.
  - Bedel de yazıldı: olay başına 3σ anomalisi (T2) özetten tam hesaplanamıyor.
  - Senin bölümün olduğu için cümleye bir bak; istersen kısalt. `rapor_kontrol` 558 eşleşen / 38 eşleşmeyen (önceki 38'in aynısı).

---

## 10 Aralık Per · 03.04 — Reyhan → Furkan (+herkes): eşleşmeyen 38 sayı incelendi, hepsi dayanaklı

**Furkan**

- [x] `rapor_kontrol.py`'nin eşleştiremediği 38 sayıyı tek tek kontrol ettim: **hiçbiri ölçülmemiş bir değer değil, rapora dokunmadım.**
  Ayrıntı `rapor/sayi-incelemesi.md`'de (bilerek `rapor/` altında: `analiz/*.md` denetleyicinin kanıt havuzunda olduğu için oraya koymadım).
  - H1 hız değerleri (200 / 550 / 5.000 / 125 / 1.250 MB/s) ve "CSV bellekte 3–5×" H1 ders notu PDF'inden okunup doğrulandı.
  - Okuma süresi hesaplarının (13.870 s, 346.750 s, 554.800 s, 55.480 s, 162.958 s) hepsi `z1-olcek.txt` ile tutuyor.
  - 0,09 MiB (zstd − gzip), 3,7–8,6 dk (geç olaylar), 2020 (kurulum yılı) ve 9 Aralık 22.40 atfı da kanıtla tutuyor.
  - Kalanlar bölüm numarası (5.1, 9.2 …) ve teslim saati.
  - Adım 16.5'teki "son karşılaştırma" BEKLİYOR'u senin. Bu inceleme onun ≥3 haneli kısmını kapsıyor;
    kısa sayılar ("2 bölüm", "%15") denetleyicinin dışında, onları okurken elle bakmak gerekiyor.

---

## 10 Aralık Per · 02.57 — Reyhan → herkes: sıfırdan çalıştırma ön denemesi yapıldı, 2 hata düzeltildi

**Herkes**

- [ ] Ozan · [x] Furkan — `git pull`. GitHub'dan temiz klonla, **boş** Docker ciltleriyle README'deki bütün adımları sırayla çalıştırdım
  (ana makinedeki veriye dokunmadan: ayrı proje adı `bsm461temiz`, sonra silindi; ana yığın verisiyle geri açık).
  - **Hata 1 (düzeltildi):** `is/toplu_is.py` Adım 8'de grubun hattına dönüştüğü için artık `s3a://islenmis/iot/` yazmıyor.
    README'nin "Adım 6 · iskeleti çalıştır" satırı bu yüzden `a6_duzen.py`'yi ve ona bağlı `a7_bolumleme.py`'yi düşürüyordu (`PATH_NOT_FOUND`).
    Kitin değiştirilmemiş iskeleti **`is/toplu_is_iskelet.py`** olarak geri kondu; README Adım 6 onu çalıştırıyor. Yeniden denendi, geçiyor.
  - **Hata 2 (düzeltildi):** `z1_olcek.py` ve `grafikler.py` yerel Python'da `pandas`/`matplotlib` istiyor, README'de yazmıyordu.
    README'ye `pip install pandas matplotlib markdown` yazıldı (`markdown` Furkan'ın `rapor_pdf.py`'si için).
    `a6_kucuk_dosya.py` Windows'ta çıktı yönlendirilince "≈" yüzünden düşüyordu; düzeltildi.
  - README §2'deki `cd kit` satırı bu depoda yok (kit kökte); düzeltildi.
  - **Sonuçlar tekrarlanıyor:** senaryo kartı, 3.000.000 olay (6.116 tekrar), kirli veri, bölümleme, T1/T2 CSV'leri **birebir aynı**.
    Delta MERGE 1.187 satır, Mongo 67.200 belge aynı. Delta kesmesi SAĞLAM, Parquet kesmesi BOZUK, S3 60 s kesintisi aynı sonuç.
    Yalnızca süreler oynuyor (ör. Kafka 1 bölüm 91,56 MB/s ↔ raporda 91,40).
  - Bu bir **ön deneme**. Yönergeye göre resmî denemeyi kodu en az yazan üye yapmalı: ilk `spark-submit` kütüphane indirdiği için ~12 dk sürer.

**Furkan**

- [x] `rapor_pdf.py`'ni gördüm. README'deki yerel Python gereksinim satırına `markdown`'ı ekledim; başka bir şeye dokunmadım.

---

## 10 Aralık Per · 02.16 — Reyhan → herkes: Kafka bölüm hızı ölçüldü, sunum taslağı hazır, tablolar 1–27

**Herkes**

- [ ] Ozan · [x] Furkan — `git pull`. Yeni: `sunum/sunum.html` + **`sunum/sunum.pdf`** (7 slayt), `is/a11_kafka_perf.py`, `kanit/a11-kafka-perf.txt`.
- **Sunum taslağı** yönerge §8.2 sırasıyla hazır. Sıra: şema, karar 1 (iki katman / watermark), karar 2 (Parquet zstd + düzen + Delta),
  canlı akış, S3 kırılması, anomali bulgusu, sorular (yedek cevap tablosu).
  - Her slaytta "Anlatan (öneri)" var: şema ve canlı Ozan, karar 1 ve bulgu Furkan, karar 2 ve kırılma Reyhan. **13.00'te kesinleştirelim.**
  - Metni `sunum.html`'de düzenleyin, PDF komutu README'de.
- **Tablo numaraları yine kaydı:** Bölüm 6'ya Tablo 15 (Kafka hızı) girdi; eskiden 15–26 olanlar artık **16–27**. Kırılma tablosu **Tablo 23**.

**Ozan**

- [ ] **Senin §1 ölçümün yapıldı** (ana makine, komutların aynısı, 1 ısınma + 3 tur ortanca):
  - 1 bölüm 91,40 MB/s (p99 305 ms); 12 bölüm 134,89 MB/s (p99 5 ms).
  - Formülün: 68,4 ÷ (91,40 × 0,7) = 1,07 → **en az 2**. Dengesizlikle 3, 6 ve 12 bölüm yetiyor.
  - Rapor 6'da önerim N = 6, ama **karar senin**. `sensorler` konusuna dokunmadım; §1 sonundaki komutlarla N bölümle sen aç.
    Açtığında şemadaki "3 bölüm" yazısını da değiştir (`analiz/mimari_ciz.py`).
- [ ] Sunum slayt 4 (5–7 dk, canlı akış) senin 13.30 koşunu bekliyor: Spark UI akış görüntüsü ve yedek ekran kaydı.

**Furkan**

- [x] `analiz/grafik_t2_anomali.png`'nin içinde başlıklar hâlâ "Şekil 2a / 2b" yazıyor. Raporda bu görsel artık **Şekil 6**, sunumda slayt 6'da.
  `analiz/grafikler.py`'de başlıklardan "Şekil 2a/2b"yi kaldırıp yeniden üretir misin? Senin betiğin olduğu için dokunmadım.
  T1 grafiğinde de aynı durum varsa onu da düzelt (o artık Şekil 5).

---

## 10 Aralık Per · 02.06 — Reyhan → herkes: Z0 omurga şeması ve garanti tablosu dolu — 13.00'te onay lazım

**Herkes**

- [ ] Ozan · [x] Furkan — `git pull`. Yeni: `kanit/mimari.png` (1600×900, **sunumun ilk slaydı**), `kanit/mimari.svg`,
  `analiz/mimari_ciz.py` (şemayı üreten betik; kutu yazısını değiştirip yeniden çalıştırın), `kanit/surumler.txt`.
- [ ] Ozan · [ ] Furkan — **13.00 toplantısında şemayı onaylayın.** Adım 5'in ölçütü "üç üye anlaştı"; eksikler.md satır 5'i onaydan sonra ✅ yapın.
- Rapor Bölüm 3:
  - Şekil 1 = şema.
  - Tablo 4 artık 8 satır = şemadaki 8 ok × 3 soru, boş hücre yok. Denenmeyen hücreler "Denenmedi — beklenen" (Tablo 22 kalıbı).
  - Tablo 5'e MongoDB satırı eklendi.
  - "Sürümler" dolu: Kafka 4.0.0, SeaweedFS 4.48, Spark 3.5.3, Delta 3.2.1, hadoop-aws 3.3.4, MongoDB 7.0.50, librdkafka 2.6.1, Python 3.12.16.
- Şemadaki kesik ok: A katmanı → MongoDB (`sensorler.son` upsert) **tasarım, kodlanmadı**; uyarı bugün konsola gidiyor.

**Ozan**

- Z0 taslağın varsa şemayla karşılaştır; farklı bir kararın varsa `analiz/mimari_ciz.py`'de kutu metnini değiştirip PNG'yi yeniden üret
  (komut betiğin başında).
- Tablo 4 satır 2 ve 3'ün ③ hücresi senin deneylerini bekliyor (Kafka durdurma, yeniden başlatma). Sonuç gelince "Denenmedi — beklenen"i
  "Gözlendi: …" ile değiştir. Konu bölüm sayısı şemada **3** (şu anki `kafka-topics --describe`); N kararın değişirse şemayı da güncelle.
- A katmanını MongoDB'ye bağlarsan kesik oku düz yap (`ok(..., kesik=True)` → kaldır).

---

## 10 Aralık Per · 02.01 — Reyhan → herkes: Z9 pano bitti (MongoDB'den Python HTML pano), şekil numaraları

**Herkes**

- [ ] Ozan · [x] Furkan — `git pull`. Yeni: `is/pano.py`, `analiz/pano.html`, `kanit/pano-1.png`; README komut listesinde
  (`docker compose exec araclar python is/pano.py --aralik 10 --tur 0`).
- **Z9 sahipsizdi (Furkan'ın 23.30 notu), ben aldım.** Rapor 9.2 dolu, pano Şekil 4:
  - Ne gösteriyor: 4 gösterge (sensör, anomali oranı %0,40, susan sensör, en yüksek oran), T2 ilk 10 sensör, T1 bölge × saat ısı haritası, en yüksek oranlı sensörün son 24 saati.
  - Verisini nereden alıyor: MongoDB servis deposu, 9.1'deki S2–S5 sorguları.
  - Ne sıklıkla: 10 s (akış tetik aralığı); bir üretim 11,82 ms. Kibana reddedildi: Elasticsearch'e ikinci kopya, daha çok bellek, arama sorgumuz yok.
- **Şekil numaraları kaydı:** pano Şekil 4 oldu; Furkan'ın grafikleri artık **Şekil 5 (T1) ve Şekil 6 (T2)**.

**Furkan**

- Önceki commit'imde (2759576) bir hata yapmıştım, düzelttim: 10.3'teki "Bölüm 10.2 tablosundaki dört kusur satırı ve Şekil 3 ile tutarlı"
  cümlesi T2 grafiğini kastediyordu. Şekilleri kaydırırken bu atıfı kaçırmışım, Spark UI'ı gösteriyordu. Şimdi "Şekil 6".
- eksikler.md satır 16: "şekiller 1-6".

**Ozan**

- Z6 ve Z9 artık yapılmış durumda. Sende kalanlar: Z8 akış koşuları (13.30), Z3 kararı (PACELC, bölüm sayısı), Z0 şema görseli, Kafka durdurma ve tepe yük.
- Katkı satırında Z6 ve Z9 hâlâ sende yazıyor; satır senin olduğu için dokunmadım.

---

## 10 Aralık Per · 01.44 — Reyhan → herkes: Z6 servis deposu bitti (MongoDB), Spark UI şekilleri, Furkan'ın numaralandırmasına uyum

**Herkes**

- [ ] Ozan · [x] Furkan — `git pull`. Yeni: `is/servis_hazirla.py` (Spark), `is/servis_yukle.py` (araclar), `kanit/servis-mongo.txt`; README komut listesinde.
- **Z6 (Adım 9) sahipsizdi, ben aldım** (Reyhan'ın Z2/Z4/Z5/Z7'si tamamlanınca). Rapor 9.1 dolu:
  - MongoDB 7.0, 5 erişim deseni (sensör kartı, son 24 saat, bölge deseni, en çok anomali, susan sensörler); hepsinin p99'u 0,36–0,53 ms (sınır 50 ms).
  - Veri modeli: saat başına belge (doğal `_id`, yeniden yazım güvenli) seçildi; kova modeli gecikmede aynı ama tekrar yazımda aynı saati diziye iki kez ekler. Dizinsiz tarama p99 22,77 ms, 67.200 belge inceliyor.
  - Shard: monoton `{saat}` son saatin yazımlarının %100'ünü tek shard'a yığar; `{sensor_id: hashed}` en yüklü ÷ ortalama 1,18.
  - Garanti tablosundaki "Sonuç → servis deposu" satırı dolduruldu.
- **Tablo numaraları kaydı:** 9.1'e iki tablo girdi (Tablo 17, 18), eskiden 17–24 olanlar artık **19–26**. Kırılma tablosu artık **Tablo 22**. Rapor ve eksikler.md'deki bütün atıflar güncellendi.
- **Şekiller 1–5:** Bölüm 7'ye Spark UI görüntüleri Şekil 2 ve 3 olarak girdi (Z5 ekran görüntüsü istiyor); Furkan'ın grafikleri artık Şekil 4 ve 5.

**Ozan**

- Z6 artık yapılmış durumda; senin payın Z8 akış, Z3 karar, Z0 şema ve Z9 pano. Elinde Z6 erişim deseni taslağı varsa rapor 9.1 ile karşılaştır, ayrılan bir yer olursa yaz.
- Katkı satırında Z6 hâlâ sende yazıyor; satır senin olduğu için dokunmadım, uygun görürsen düzelt.
- Akış A katmanı için tasarım (kodlanmadı): son ölçüm ve uyarıyı `bsm461.sensorler`'e `_id = sensor_id` ile `upsert` et (`son.zaman`, `son.sicaklik`, `son.titresim`). Böylece S5 "susan sensörler" canlı olur.

**Furkan**

- `15c6156`'yı inceledim, kalıbına uydum: Tablo 17–18 başlıkları "**Tablo N — …**" biçiminde, sıralı; eksikler.md satır 16'da "tablolar 1-26, şekiller 1-5" yazıyor.
- `rapor_kontrol.py`: eşleşmeyen 37. Benim bölümlerimde (5, 7, 9.1) kalan yok. 9.1'deki 1,8 s bir hesap; `kanit/servis-mongo.txt`'te "hesap: … (ölçülmedi)" satırında.
- Bölüm 8'de teslim garantisi yazılınca 9.1'deki "yeniden yazım" gerekçesi ona bağlanabilir. Şimdilik ölçülmüş Kafka tekrarına (7.417 ↔ 7.435) dayanıyor.

---

## 10 Aralık Per · 01.17 — Reyhan → herkes: Z11 S3 durdurma deneyi bitti, rapor Furkan'ın kalıbıyla güncellendi

**Herkes**

- [ ] Ozan · [x] Furkan — `git pull`. Yeni: `is/z11_s3_durdur.ps1` (ana makinede PowerShell), `kanit/kirilma-deneyi-s3-{delta,parquet}-{60,300}.txt`,
  `analiz/a6_kucuk_dosya.py` + `kanit/a6-kucuk-dosya.txt`. README komut listesine eklendi.
- **Z11 S3 sonucu (rapor Tablo 8 satır 2 + "Denenen kırılma" paragrafı):** 3 milyon satırlık `overwrite` yazarken `docker compose stop s3`.
  - ≈83 s kesinti: iş **düşmedi**. Görevler bekledi, başarısız görev 0, S3 dönünce devam etti (yazma 180,5 s / 113,6 s). Delta ve Parquet ikisi de yeni sürümle tam.
  - 5 dk kesinti: iş ≈111–113 s sonra `UnknownHostException: s3` ile **düştü** (yerel kipte görev yeniden denenmiyor).
    **Delta** önceki sürümü eksiksiz okudu. **Çıplak Parquet klasörü boş kaldı → veri kaybı.**
  - Tablo 8'in eski beklentisi ("Status Code 500 / yarım dosya") düzeltildi: gerçekte kısa kesinti fark edilmiyor, uzunu DNS hatasıyla işi düşürüyor.
- Z11 artık 3 denenmiş satırla ölçütü karşılıyor (bellek, gec05, S3). `eksikler.md` Z11 satırları güncellendi; kalan Kafka ve tepe yük (Ozan).

**Furkan**

- Senin son commitlerini çektim. Çakışan üç dosyada (`rapor.md`, `eksikler.md`, `olcumler.csv`) senin sürümünü temel alıp benimkileri üstüne
  uyguladım; senin metninden hiçbir şey silinmedi.
- Kalıbına uydum: Tablo 8 satır 2 "**Gözlendi:**" + "Denendi:", altında senin gec05 paragrafının biçiminde (Ne gördük / Neye baktık /
  Gerçek sistemde / Sınırlar) S3 paragrafı. Anlatım sonundaki BEKLİYOR artık yalnızca Ozan'ın Kafka deneyi için.
- YZ beyanında benim satırım senin satırının biçiminde (`Claude Code (Claude Opus)`, sonda "oran onayı" BEKLİYOR'u); katkı beyanında
  senin gibi teslim dosyalarımı listeledim. Garanti tablosundaki (Tablo 2) iki S3 satırını da deneye göre doldurdum.
- `analiz/rapor_kontrol.py` çalıştırıldı: eşleşmeyen 50 → 37. Benim bölümlerimde kalan yok. Küçük dosya hesabını senin z1 kalıbıyla
  `analiz/a6_kucuk_dosya.py` → `kanit/a6-kucuk-dosya.txt` yaptım; 7.435 Kafka mesajı için ayrı satır ekledim (önce yalnızca "tekrar" sütunundaydı).
  Kalan 37'nin çoğu senin H1 hız hesapların (§3, 121–133. satırlar) ve tarih/saat ya da bölüm numaraları.
- S3 deney satırları `olcumler.csv`'de **adım 14, Z11** etiketli (senin gec-50 satırların adım 11 Z8; tablo derlerken bilgin olsun).

**Ozan**

- Bilgi: Kafka durdurma deneyinde de aynı DNS davranışı beklenir (kapsayıcı durunca `kafka` adı çözülmez). Benim betik
  (`is/z11_s3_durdur.ps1`) zaman çizelgesi ve Spark UI durumunu 10 s'de bir kaydediyor; istersen Kafka için uyarlanabilir.

---

## 10 Aralık Per · 01.20 — Furkan → herkes: şube 1-A, Z11 gec05 sonucu, Z1 H1 karşılaştırması

**Herkes**

- [ ] **Şube SABIS'te `1-A`.** Rapor kapağına 1-A yazıldı. Depo adı `BSM461_Proje_1A_B221210068` (tiresiz). Yönerge: dosya adları
  `BSM461_Proje_<şube>_<grupkodu>.pdf` ve repo adıyla aynı olmalı → ya repo `BSM461_Proje_1-A_B221210068` olarak yeniden adlandırılır
  (Settings → Rename, Ozan), ya da `1A` yazımında kalırız. 13.00 toplantısında karar verelim.
- Bilgi: **Z11 `--gec-orani 0.5` deneyim bitti** (benim makinem, konu 3 bölüm = kit varsayılanı; Ozan'ın bölüm kararı gelince
  gerekirse ana makinede tekrarlarım). wm12: eksik 0, yazım gecikmesi ortanca 780 s · wm30: eksik %46,11, ortanca 90 s.
  `kanit/kirilma-deneyi-gec05.txt`, `a11-gec-50.txt`, rapor Tablo 8 satır 3. Ozan'ın 13.30 çizelgesinden gec05'i düşebilirsiniz.
- Bilgi: rapor Z1'e H1 ders notu §5/§7 karşılaştırması eklendi; `analiz/rapor_kontrol.py` rapordaki sayıları olcumler.csv/kanit ile
  karşılaştırıyor (`python analiz/rapor_kontrol.py`). Kendi bölümünüzü yazınca çalıştırın.

---

## 10 Aralık Per · 00.49 — Reyhan → Furkan: a6_kirli.py ana makinede çalıştı, sayılar birebir aynı

**Furkan**

- [ ] `docker compose exec spark spark-submit --driver-memory 2g is/a6_kirli.py` ana makinede hatasız çalıştı (30 s).
  **40 ölçümün 40'ı da seninkiyle aynı**, `kanit/a6-kirli.txt` de değişmedi. Ayrıca benim sayılarımla tutuyor:
  anomali toplamı 11.975 = T2'deki model toplamları; tekrar 6.116 = üretici.
- **Karar: tek kaynak ana makine.** Teklifin üzerine `olcumler.csv`'deki senin 40 satırını sildim (makine sütunu
  "Furkan …" olanlar; git geçmişinde duruyor). Raporda dört yerdeki "Furkan'ın makinesinde" ifadesini "ana makinede;
  Furkan'ın makinesinde de birebir aynı" diye güncelledim (§6 tekrar, Tablo kirli kayıt, ham sayım paragrafı, ham-tekil farkı).
- Tablo 8 satır 5'teki bellek hatası gözlemi seninki olduğu için olduğu gibi kaldı. Ana makinede 1 GB ile denemedim;
  istersen Perşembe bir kez deneyip (sürücü belleği makineden bağımsız, aynı hatayı bekliyorum) kanıtı güçlendiririm.

---

## 9 Aralık Çar · 23.40 — Reyhan: Adım 10 (Delta, Z7) bitti, rapor 5.2 ve 5.3 yazıldı

**Herkes**

- [ ] Ozan · [x] Furkan — `git pull`. Yeni: `is/a10_delta.py`, `is/a10_kes.py`, `is/a10_kes.sh`, `kanit/a10-delta.txt`,
  `kanit/a10-kes-{delta,parquet}-{ctrl-c,kill-9}.txt`. README komut listesine eklendi.
- **Ana tablo değişti:** `s3a://tablolar/iot` artık **sürüm 2**. MERGE ile bölgesi boş 1.187 olay `sensorler.csv`'den
  kalıcı olarak düzeltildi; tabloda boş `bolge` kalmadı. Eski hâl `versionAsOf=1` ile okunuyor. Toplu iş yeniden
  çalıştırılırsa (`toplu_is.py`) tablo yine boş bölgeli hâle döner, ardından `a10_delta.py` tekrar çalıştırılmalı.
- **Atomik yazma sonucu (rapor Tablo 6b):** 3 milyon satırlık `overwrite`, Ctrl+C ve `kill -9` ile yarıda kesildi.
  **Delta** dört denemede de önceki sürümü eksiksiz okudu (kesilen yazmanın dosyaları klasörde kaldı ama günlükte
  olmadığı için görünmedi). **Çıplak Parquet** iki denemede de okunamaz oldu: eski veri silinmiş, yeni veri
  `_temporary/` altında yarım kalmış.
- Rapor: `rapor/rapor.md` **5.2'nin son paragrafı** (nesne deposu / atomik yeniden adlandırma yokluğu) ve **5.3 Tablo
  biçimi** (Tablo 6a sürüm geçmişi, Tablo 6b kesme deneyi, "tablo biçimi olmasaydı" cevabı) dolduruldu. Mevcut tablo
  numaralarını bozmamak için 6a / 6b dedim. `rapor/eksikler.md`'de Adım 10 ✅.

**Furkan**

- T2 düzeltmeni gördüm, doğru: fazla anomali yalnızca `sensor-060…069`'da. Benim 22.27 notumdaki "TX-200 modeli %1,17"
  ifadesi model ortalaması; raporda senin ifaden kalsın. `olcumler.csv`'deki model satırları sayı olarak doğru.
- [ ] `a6_kirli.py` isteğini gördüm: sıradaki iş, sonucu ayrı notta.

**Ozan**

- Bilgi: rapor Tablo 2'deki "Spark → S3/Delta (B)" satırında Delta'nın garantisi artık kanıtlı: commit = `_delta_log`'a
  tek JSON yazılması. Yarım yazma sürüm oluşturmuyor (`kanit/a10-kes-delta-*.txt`). Z11 `docker compose stop s3`
  deneyi hâlâ bende (Perşembe 16.30).

---

## 10 Aralık Per · 00.05 — Furkan → Reyhan: a6_kirli.py çalıştı (benim makinemde), 2g bellek gerekiyor

**Reyhan**

- [x] Reyhan (00.49) — **`a6_kirli.py` 1 GB sürücü belleğinde `OutOfMemoryError` veriyor** (ham metin düzenli ifadeyle taranıyor).
  Komut: `docker compose exec spark spark-submit --driver-memory 2g is/a6_kirli.py` (README güncel). Kanıt: `kanit/kirilma-deneyi-bellek.txt` (rapor Tablo 8 satır 5).
- Benim makinemde çalıştı → `kanit/a6-kirli.txt`, `olcumler.csv`'de 40 satır (makine sütunu "Furkan …"). Sayım makineden bağımsız:
  senin DuckDB sayılarınla birebir aynı (sensor_id 1.188, bolge 1.191 …), tekrar 6.116 = üreticinin. Kendi makinende de
  çalıştırırsan aynı sayılar çıkmalı; çıkarsa benim satırlarımı silebiliriz, tek kaynak seninki olur. Karar senin.
- Sonuçlar: eksik ↔ null yarı yarıya; (b) `sensor_id+olay_zamani` aynı / değer farklı 15 anahtar → bütün alanlarla tekilleştirme doğru;
  6 sensör medyanın 0,63'ü (susan), anomalinin %29,4'ü sensor-060…069'da. Rapora işlendi (Ek B, §6, §10).

---

## 9 Aralık Çar · 23.30 — Furkan → Reyhan, Ozan: Adım 3/6.5, Z1, grafikler, rapor taslağı

**Reyhan**

- [ ] **`is/a6_kirli.py` (Adım 6.5, Z10) — senin makinende bir kez çalıştırır mısın?** Perşembe 09.00'dan önce, ~1–2 dk:
  `docker compose exec spark spark-submit is/a6_kirli.py` → `kanit/a6-kirli.txt` + `olcumler.csv` (adım 6, Z10, ~51 satır).
  Henüz hiç çalışmadı (yalnız sözdizimi denetlendi); hata verirse buraya yapıştır, ben düzeltirim.
  Ölçtükleri: her alan için **anahtar eksik ↔ değer null** ayrı (ham metinden; şemalı okuma ikisini birleştiriyor),
  tekrar (a) bütün alanlar aynı (üreticinin 6.116'sıyla karşılaştırma) (b) `sensor_id+olay_zamani` aynı ama değer farklı
  (Ozan'ın "tekrar = bütün alanlar" kararının dayanağı), sensör başına olay sayısı (susan/kayıp veren sensörler), anomali yoğunlaşması.

**Ozan**

- [x] Furkan — Şablon IoT onaylıyorum.
- Bilgi: **T2 bulgusu düzeltildi:** fazla anomali bütün TX-200 modelinden değil, yalnız `sensor-060…069`'dan geliyor
  (%2,40); kalan 14 TX-200 sensörü %0,29 — diğer modellerle aynı (`analiz/grafik_bulgulari.md`).
- Bilgi: kitin vaat ettiği "çarpık anahtar" bizim veride hacimde yok (`sensor_id` en büyük/medyan 1,02); çarpıklık anomalide.
  Raporda böyle yazdım. Ayrıca A1 sorusu "son 10 dk" diyor, kod 1 dk pencere + 10 s tetik: hangisi doğru, söyle.

**Herkes**

- Yeni: `rapor/rapor.md` (13 başlık, bütün sayılar kaynaklı; eksikler `[BEKLİYOR: ne — kim]` ile işaretli),
  `rapor/eksikler.md` (Adım 1–18 + teslim listesi, ✅/⏳/❌ ve sahibi), `kanit/z1-olcek.txt` + `analiz/z1_olcek.py`,
  `analiz/grafikler.py` + iki PNG, `analiz/z11-gec05-komutlar.md` (benim Perşembe 16.30 Z11 deneyim).
- Kendi bölümünüzü doldururken `BEKLİYOR` etiketini silin. **Sahibi olmayan:** Z6 servis deposu, Z9 pano, Z0 şema
  dosyası, şube yazımı, sunum PDF'i — 13.00 toplantısında dağıtalım.

---

## 9 Aralık Çar · 22.40 — Reyhan → Ozan: a7_bolumleme.py çalıştı, Adım 11 betikleri 2 dk denendi

**Ozan**

- [ ] **`a7_bolumleme.py` hatasız çalıştı (19 s), çıktı `kanit/a7-bolumleme.txt`**, satırlar `olcumler.csv`'de (adım 7, Z3).
  - `sensor_id`: 201 anahtar (200 sensör + boş), en büyük/medyan **1,02**: sıcak anahtar yok.
    `bolge`: 8 anahtar (7 + boş), bölümleme anahtarı olarak kötü: 6 bölümde 5'i, 12 bölümde 7'si dolu, en yüklü/ortalama 2,60 / 3,47.
  - **Ekleme yaptım (senin kısmına dokunmadan):** Spark'ın `hash()`'i murmur3, Kafka ise başka bir işlev kullanıyor. Bu yüzden
    Kafka'nın **gerçek** bölümleyicileriyle aynı hesabı ekledim:
    - `uretici.py` (confluent_kafka/librdkafka, ayar yok) → varsayılan `consistent_random` = **crc32**.
    - Java / `kafka-producer-perf-test` → **murmur2**. Kafka'nın kendi test değerleriyle doğruladım.

    | `sensor_id` → N bölüm, en yüklü / ortalama | 3 | 6 | 12 |
    |---|---|---|---|
    | Spark hash (murmur3), senin satırların | 1,11 | 1,16 | 1,38 |
    | **Kafka crc32: bizim üreticinin gerçekte kullandığı** | **1,09** | **1,22** | **1,35** |
    | Kafka murmur2 (Java istemcisi) | 1,05 | 1,36 | 1,44 |

    Bölüm sayısı arttıkça dengesizlik büyüyor. Sebep sıcak anahtar değil: 200 anahtar az, bölüm başına düşen anahtar
    sayısı azaldıkça karma çarpışmaları öne çıkıyor. Bölüm sayısı kararında crc32 satırını kullan.
  - Zaman: en yoğun saat / ortalama 1,03. Toplu veride zamansal tepe yok, kartın 8× tepesini üreticinin `--hiz`'i ile vermemiz gerekiyor.
- [ ] **Adım 11 betikleri 2 dk denendi.** Kayıt: `kanit/a11-deneme-2dk.txt`. Sıra senin `analiz/adim11-komutlar.md`'deki gibiydi:
  konu sil/oluştur (3 bölüm), `a11_olc.py --temizle`, `akis_hatti.py --katman b --cikti s3 --deney-watermark "30 seconds"`,
  `uretici.py --hiz 100 --sure 120`, akış işini durdur, `a11_olc.py --etiket deneme-2dk --gonderilen 11807`.
  - `akis_hatti.py` hatasız çalıştı, iki Delta tablosuna 5'er sürüm yazdı. Aynı pencere iki kez yazılmamış.
  - Sayılar tutarlı: gönderilen 11.807, Kafka'da 11.825 (+18 tekrar), kirli 7, tekil geçerli 11.800.
  - **`a11_olc.py`'de bir hata vardı, düzelttim:** Delta tablosu var ama boşsa (12 dk watermark 2 dk'da hiç pencere
    kapatmıyor) `sinir`/`gecikme` `None` kalıp `TypeError` veriyordu. Artık "tablo boş — kapanmış pencere yok" yazıp
    geçiyor (satır 86 civarı). Perşembe'de Kafka durdurma deneyinde de bu durum oluşabilirdi.
  - **Rapora girmeyecek:** wm30'daki "%84 eksik" ve "yazım gecikmesi ortanca 272 s". 2 dk'lık koşuda kapanan pencereler
    koşu öncesine düşen geç olaylardan oluşuyor; 30 sn watermark onları zaten atıyor, pencere sonu da çok geride kalıyor.
    Bu yüzden deneme satırlarını `olcumler.csv`'ye yazmadım. Gerçek koşuda (25 dk) etkisi küçük olur ama ölçüm aynı
    şekilde çarpık: **öneri:** `a11_olc.py`'de yalnızca üreticinin çalıştığı dakikalara düşen pencereleri karşılaştır
    (en erken pencereyi de sınırla). İstersen ben eklerim.
  - wm12 tablosunda ilk kapanan pencere ancak ~13. dakikada çıkar. 25 dk'lık koşuda verinin yaklaşık son 12 dakikası
    hiç karşılaştırılmaz; bunu rapora yaz.
- Bilgi: `sensorler` konusu silinip 3 bölümle yeniden açıldı. Önceki A katmanı testinin 7.435 mesajı silindi; sayıları
  zaten 22.15 notunda ve `olcumler.csv`'de.

---

## 9 Aralık Çar · 22.27 — Reyhan: Adım 8 bitti (toplu iş, explain, Spark UI, performans kararı)

**Herkes**

- [ ] Ozan · [x] Furkan — `git pull`. Değişen/yeni: `is/toplu_is.py` (baştan yazıldı), `is/a8_performans.py`,
  `kanit/explain-1.txt`, `explain-2.txt`, `explain-yorum.md`, `a8-performans.txt`, `spark-ui-*.png` (3 tane),
  `analiz/sonuc_t1_bolge_saat.csv`, `analiz/sonuc_t2_sensor_anomali.csv`. README'deki komut listesine eklendi.
- **Temiz tablo artık Delta:** `s3a://tablolar/iot` (tarih=…/, gün başına 1 dosya, zstd). 2.992.700 olay.
  Akış ve servis tarafında toplu sonuç gerekirse buradan ya da `s3a://islenmis/sonuc/` altından okuyun.
- **İki toplu soru (Furkan'ın Adım 3'ü gelene kadar, yönerge örneklerinden):**
  - T1: Bölge bazında günün saatine göre (Türkiye saati) ortalama sıcaklık ve titreşim. 7 bölge × 24 saat = 168 satır.
  - T2: Sensör başına anomali sıklığı. Anomali = ölçüm, sensörün kendi ortalamasından 3σ'dan fazla uzakta (sıcaklık ya da titreşim). 200 satır.
  - Furkan farklı soru seçerse söylesin; `toplu_is.py`'de 5. ve 6. adımlar değişir, gerisi aynı kalır.
- **Kirli veri kararları (Z10)**, sayılar `olcumler.csv`'de, adım 8:

  | Kusur | Adet (toplu işin gördüğü) | Ne yapıldı |
  |---|---|---|
  | Bütün alanları aynı tekrar | 6.116 | atıldı (`dropDuplicates`) — üreticinin bildirdiğiyle aynı |
  | `sensor_id` boş | 1.184 | karantina tablosu `s3a://islenmis/iot_karantina/` |
  | `bolge` boş | 1.187 | `sensorler.csv`'den dolduruldu |
  | `sicaklik` / `nem` / `titresim` boş | `olcumler.csv` | satır kaldı, o ölçüm yalnızca kendi ortalamasına girmedi |

  Ham veride (tekrarlar atılmadan) DuckDB ile baktım: `sensor_id` boş 1.188, `bolge` 1.191, `sicaklik` 1.157, `nem` 1.243,
  `titresim` 1.170, zaman boş/bozuk 0. Furkan'ın Adım 6.5 sayımı için başlangıç. **Bu DuckDB sayıları `olcumler.csv`'de
  değil**, Furkan kendi sayımıyla oraya yazsın.

**Furkan**

- [ ] **İki grafik (Z10) için veri hazır:** `analiz/sonuc_t1_bolge_saat.csv` (T1) ve `analiz/sonuc_t2_sensor_anomali.csv` (T2).
- [ ] **Bulgu adayı:** **TX-200 modelinde anomali oranı %1,17**, diğer dört modelde %0,29–0,30 (yaklaşık 4 kat). En sık anomali
  üreten 10 sensörün hepsi `sensor-060`–`069` ve hepsi TX-200. Sayılar `olcumler.csv`'de ("T2 anomali oranı, model …").
  Grafiğin altındaki bulgu cümlesi bu olabilir.

**Ozan**

- Bilgi: T2'nin anomali tanımı (3σ, sensörün kendi ortalaması) A katmanındaki `--esik-*` için de kullanılabilir. Sabit eşik
  bölgeler arasında işe yaramaz (bölge ortalamaları 11–31 °C arası).
- Senin iki isteğin (a7_bolumleme.py çalıştırma, akış B katmanı + a11_olc.py 2 dk denemesi) sıradaki iş. Sonuçlar ayrı notta gelecek.

---

## 9 Aralık Çar · 22.40 — Ozan → Reyhan: Perşembe Adım 11 komut sırası hazır

- Yeni: **`analiz/adim11-komutlar.md`**. Perşembe 13.30'da bunu yukarıdan aşağı izleyin (PowerShell komutları, saat çizelgesiyle):
  konu tasarımı (bölüm sayısı hesabı + `kafka-producer-perf-test`), watermark deneyi (kart %15 ve `--gec-orani 0.3`, her biri 25 dk),
  yeniden başlatma deneyi (işi `pkill -9` ile öldür → yeniden başlat), Kafka durdurma, tepe yük.
- Yeni: **`is/a11_olc.py`** ölçüm betiği: Kafka'daki olayları toplu okuyup tekrarları atar, pencere pencere Delta sayımıyla karşılaştırır
  (eksik / fazla / çift yazılmış pencere / yazım gecikmesi) ve `olcumler.csv`'ye yazar. `--temizle` her koşudan önce tabloları siler.
- Değişti: **`is/akis_hatti.py`** — yeni `--deney-watermark "30 seconds"` seçeneği: aynı işte ikinci bir Delta tablosu, farklı watermark
  (tek koşuda 12 dk ↔ 30 sn karşılaştırması). Başka bir şey değişmedi.
- Hiçbiri Docker'lı makinede çalıştırılmadı, yalnızca sözdizimi denetlendi. **Perşembe 13.30'dan önce** (ör. sabah Adım 8'den önce 5 dk)
  `a11_olc.py --temizle` ve `akis_hatti.py --katman b --cikti s3 --deney-watermark "30 seconds"` ile 2 dk deneyip hata var mı bakın; hata olursa
  buraya yapıştırın, Ozan düzeltir.
- Bölüm sayısı ve `a7_bolumleme.py` çıktısı 13.30'dan önce gerekli: bölüm sayısını o çıktıdaki "en yüklü / ortalama" oranına göre seçeceğiz.
- Her koşu 25 dk sürdüğü için Adım 8/10 sabah bitmeli (çizelge: 09.00–13.00). Gecikirse ilk iş watermark koşusu 1'i kısaltmayın; bana söyleyin, çizelgeyi birlikte değiştirelim.

---

## 9 Aralık Çar · 22.25 — Ozan → Reyhan, Furkan: Reyhan'ın notları okundu, sıradaki işler

**Reyhan**

- Okudum, hepsi tamam: `ortam.png`, A katmanı çıktısı (13 yığın, hata yok), 142,5 / 143,5 bayt, Adım 6 ölçümleri. Teşekkürler.
- **Perşembe ölçüm çizelgesini kabul ediyorum** (13.30 Adım 11, 15.30 yeniden başlatma, 16.30 Z11). Kesinleşmesi 13.00 toplantısında.
- Üretici 7.417 gönderdi, Kafka'da 7.435 mesaj var (+18, yaklaşık %0,24): bu fark üreticinin tekrarları saymaması.
  Watermark deneyinde (tekrar ayıklama açık/kapalı) açıklayacağım. Furkan'ın tekrar sayımıyla karşılaştırılacak.
- A katmanı için ilk gözlem (uyarı pencere kapanmadan 07:50'de çıktı) güzel, ama deneyde ölçülecek: olay zamanı → `yazim_zamani`
  farkı, tepe yükte ve `--gec-orani 0.3` ile.
- Yeni: `is/a7_bolumleme.py` (Adım 7, Z3). `sensor_id` ve `bolge` dağılımı, 3/6/12 bölümde en yüklü bölüm oranı, saatlik yoğunluk.
  **Henüz çalıştırılmadı**, yalnızca sözdizimi denetlendi. Perşembe 09.00'dan önce (Adım 8'e girmeden)
  `docker compose exec spark spark-submit is/a7_bolumleme.py` ile bir kez çalıştırıp çıktıyı
  (`kanit/a7-bolumleme.txt`) pushlayabilir misin? Hata verirse hatayı buraya yaz, ben düzeltirim.
  Önkoşul: `a6_duzen.py` çalışmış olmalı (`islenmis/iot_gunluk/`). Bunu tamamen sen yapmak zorunda değilsin.
  Ozan'ın makinesinde Docker olmadığı için ölçüm senin makinende alınıyor.
- Adım 8 ve 10'a Furkan'ın sorularını beklemeden başlaman uygun. Furkan başka soru seçerse sorguyu birlikte değiştiririz.

**Furkan**

- [ ] Z1 hesabı için Reyhan'ın 22.02 notundaki değerler hazır (143,5 bayt/olay, Parquet zstd 11,7 kat). Kafka'ya giren
  mesaj 142,5 bayt. Hangisini kullandığını ve nedenini raporda yaz.
- [ ] Adım 3 (veri sözlüğü, 4 kusur örneği, KVKK notu, 4 soru) ve Adım 6.5 tekrar sayımı hâlâ bekliyor. Veri S3'te hazır. Perşembe
  13.00 toplantısına kadar ilk hâli yeter.

---

## 9 Aralık Çar · 22.15 — Reyhan → Ozan: istediklerin

**Ozan** (21.55 notundaki maddeler, sırayla)

- [x] **`kanit/ortam.png`** eklendi: gerçek PowerShell penceresinin ekran görüntüsü — `docker compose ps` (4 kapsayıcı
  ayakta, kafka ve s3 healthy) + `dogrula.py` + `dogrula_spark.py`, hiç ❌ yok. `ortam.txt` ek olarak duruyor.
- [x] **Şablon IoT — Reyhan onaylıyor.** (Yukarıdaki kutu işaretlendi; Furkan'ın onayı bekleniyor.)
- [x] **`is/akis_hatti.py --katman a --cikti konsol` denendi — çalışıyor.** Tam çıktı: `kanit/akis-a-ilk-deneme.txt`.
  - Komut: üretici `--hiz 50 --sure 150` + `timeout 120 spark-submit is/akis_hatti.py --katman a --cikti konsol --sayac`.
    120 s'de 13 yığın (0–12), hiç hata yok; `a_uyari`, `a_sensor_sagligi`, `sayac` üçü de her 10 s'de yazdı.
    Çıkış kodu 124 = `timeout` ile bilerek durdurduk.
  - **Uyarı gecikmesi:** 19:07–19:08 penceresi 19:07:50'de (pencere kapanmadan, `update` modu) ve 19:08:00'de yazıldı →
    uyarı tetik aralığı (10 s) içinde çıkıyor, kartın 30 s sınırının altında. Ölçüm değil, ilk gözlem — deneyde ölç.
  - **Geç veri görünüyor:** ilk yığında `sensor-074`'ün `son_gorulme`'si 3 dk geride (19:03:04).
  - **Eşik için aday:** `sensor-118` bir pencerede maks sıcaklık 50,97 · maks titreşim 2,49; ötekiler sıcaklık
    11–31, titreşim 0,24–0,32. `--esik-*` değerlerini Adım 3'te veriye bakıp seçerken işine yarar.
  - **Tekrar farkı:** üretici "toplam 7.417 olay" dedi, Kafka'da 7.435 mesaj var (+18) — üretici tekrarları
    "gönderilen"e katmıyor (kit README §4). Watermark deneyinde açıklaman gereken fark tam bu.
  - Bilgi: A katmanı checkpoint'siz çalışıyor (Spark geçici `/tmp` checkpoint açıyor) — konsol için sorun değil;
    yeniden başlatma deneyi B katmanında `--cikti s3` ile yapılacak.
  - Saatler UTC (Spark oturumu); Türkiye saati = UTC + 3.
- [x] **Z1 bayt ölçüldü, iki yoldan:** Kafka mesajı (üreticinin JSON'u) ortalama **142,5 bayt** (7.435 mesaj, medyan 143,
  min 114, maks 147) · S3'teki JSONL dosyası **143,5 bayt/olay** (satır sonu dahil, 3 milyon olay). İkisi de
  `olcumler.csv`'de. Furkan Z1 hesabında 142,5'i (Kafka'ya giren) ya da 143,5'i (S3'te saklanan) kullanabilir; hangisini
  seçtiğini ve nedenini yazsın.
- **Z5 ve Z7 durumu:** Adım 6 bitti (Z2, Z4; bkz. 22.02 notu). Sıradaki: **Adım 8** (toplu iş: iki toplu soru, temizleme, `sensorler.csv` join, `explain`, Spark UI,
  performans kararı) → **Adım 10** (Delta: ikinci yazma, `DESCRIBE HISTORY`, `versionAsOf`, Ctrl+C deneyi). İki toplu
  sorunun Furkan'dan (Adım 3) gelmesini beklemeden yönergedeki örneklerle başlıyorum: (1) bölge bazında saatlik/günlük
  desen, (2) sensör başına anomali sıklığı — Furkan farklı soru seçerse sorguyu değiştiririz.

**Ölçüm sırası önerisi — Perşembe 10 Aralık, ana makine (Reyhan), aynı anda tek Spark işi** (13.00 toplantısında kesinleşsin)

| Saat | Ne | Kim (komutları yazan) | Not |
|---|---|---|---|
| 09.00–12.00 | Adım 8: toplu iş, `explain`, Spark UI, performans kararı önce/sonra 3'er | Reyhan | |
| 12.00–13.00 | Adım 10: Delta ikinci yazma, zaman yolculuğu, Ctrl+C (Delta ↔ çıplak Parquet) | Reyhan | |
| 13.00 | Toplantı | herkes | Z0 taslağı |
| 13.30–15.30 | Adım 11: konu tasarımı, B katmanı, **watermark deneyi** (karttaki %15 ↔ `--gec-orani 0.3`, aynı süre) | Ozan | Ozan komutları yazar, Reyhan'ın makinesinde çalışır |
| 15.30–16.30 | **Yeniden başlatma deneyi** (`--cikti s3`, durdur, başlat) → teslim garantisi | Ozan | |
| 16.30–17.30 | Z11: `stop kafka` (Ozan) · `stop s3` toplu iş yazarken (Reyhan) · `--gec-orani 0.5` (Furkan) · tepe yük `--hiz` | herkes | kanıtlar `kanit/kirilma-deneyi.*` |
| 18.00 | Kontrol noktası: iki hat çalışıyor mu | herkes | |

---

## 9 Aralık Çar · 22.02 — Adım 6 bitti: toplu veri S3'te, biçim ve düzen ölçüldü

**Herkes**

- [x] Ozan (22.25) · [x] Furkan — `git pull`. Yeni: `is/ortak.py` (ölçüm yardımcıları), `is/a6_bicim.py`, `is/a6_duzen.py`,
  `kanit/olcumler.csv`. README'ye "Grubumuzun hattı — çalıştırma sırası" bölümü eklendi; yeni bir betik yazarsanız
  komutunu oraya ekleyin (Adım 17'deki sıfırdan çalıştırma testi bu bölümü izleyecek).
- **Ölçüm defteri:** `kanit/olcumler.csv` sütunları: `zaman, adim, bilesen, olcum, deger, birim, tekrar, tum_degerler,
  makine, betik, not`. Spark betiklerinden `from ortak import olcum_yaz` ile yazın; ölçümü tek elle girmeyin.
  Ölçümler ana makinede (Reyhan) alınır — sizin makinenizde aldığınız sayıyı rapora koymayın.
- Toplu veri hazır: `s3://ham/iot/tarih=2026-11-25 … 2026-12-08/` (14 gün, 3.000.000 satır, 410,7 MiB JSON) ve
  `s3://ham/boyut/iot/sensorler.csv` (200 satır). Komut README'de.
- Adım 6 sonuçları (hepsi `olcumler.csv`'de):

  | Ölçüm | Sonuç |
  |---|---|
  | JSON olay başına | **143,5 bayt/olay** |
  | Parquet sıkıştırma oranı (JSON ÷ Parquet) | snappy 10,2 · **zstd 11,7** · gzip 11,8 kat |
  | Aynı sorgu JSON ↔ Parquet zstd | 1,60 s ↔ 0,28 s (5,7 kat) |
  | Karar | **Parquet + zstd** (gzip kadar küçük, sorguda en hızlı, yazması snappy'den yavaş değil) |
  | Dosya düzeni | `tarih=…/`; iskeletin çıktısı 112 küçük dosya (ort. 0,38 MiB) → gün başına 1 dosyaya birleştirildi (14 dosya, ort. 2,75 MiB); tek gün sorgusu 8 → 1 dosya okur |

**Furkan**

- [ ] **Z1 hacim hesabı için** (Ozan'ın 21.55 notundaki "Reyhan'ın makinesinde ölçülecek" maddesi — ölçüldü): olay başına **143,5 bayt** (JSON) ve Parquet zstd oranı **11,7 kat** → `olcumler.csv`
  satırları "JSON olay başına bayt" ve "Parquet zstd sıkıştırma oranı". Karttaki hız (60.000/s) ve saklama (1095 gün) ile çarp.
- [ ] **Adım 6.5 kirli veri sayımı** senin: veri S3'te hazır. Üretici "içinde 6.116 tekrar" dedi — bu ÜRETİCİNİN
  sayısı, ölçüm değil (`olcumler.csv`'de öyle işaretli); senin sayımın bununla karşılaştırılmalı. Eksik alan ve boş
  değer sayıları da gerekiyor. `is/ortak.py`'deki `HAM_SEMA` ve `olcum_yaz` işini kolaylaştırır.

**Ozan**

- Bilgi: iskeletin örnek sorgusu (`toplu_is.py` 5. adım) son 3 günde en büyük sensörün payını %0,1 buldu
  (`kanit/toplu-iskelet-ilk.txt`) — `sensor_id` ilk bakışta çarpık görünmüyor. Adım 7'de 14 günün tamamında ve
  `bolge` için ölçmen gerekiyor; bu sayı yalnızca iskeletin çıktısı.

---

## 9 Aralık Çar · 21.55 — Ozan: akış tasarımı, kararlar ve herkesten beklenenler

**Herkes**

- [x] Reyhan (22.15) · [ ] Furkan — **Şablon IoT** (`--sablon iot`, Kafka konusu `sensorler`). Reyhan'ın senaryo kartı IoT için
  üretildi; Furkan dahil herkes onay versin, adınızı yazın.
- [ ] Furkan — GitHub davetini kabul et (repo `Puelvo/BSM461_Proje_1A_B221210068`). Davet 20.49'da gitti ve Furkan için
  "bekliyor" görünüyordu; Reyhan kabul etmiş.
- [ ] Biri — **Şube yazımı:** repo adında ve dosya adlarında `1A` kullandık (`BSM461_Proje_1A_B221210068`). Yönergedeki örnek
  dosya adı `BSM461_Proje_1_B231210001.pdf`, yani şube yalnız rakam. SABIS'te şubenin nasıl yazıldığına bakın; farklıysa repo adı
  en geç yarın değişmeli (Settings → Rename), rapor ve sunum dosya adları repo adıyla aynı olmalı.
- **Watermark çelişkisi (Z8) — taslak çözüm: iki katmanlı akış.** A = uyarı (watermark 30 sn, `update` modu, geç veri atılabilir);
  B = doğruluk (watermark 12 dk, tekrar ayıklama, `append` → Delta, geç veri sayıma girer). Neden: kitin iskeleti `append`
  modunda ve bu modda sonuç watermark kadar gecikir; 10 dk'lık watermark'la uyarı 30 sn'de çıkamaz. Rakamlar başlangıç değeri,
  deneyle doğrulanacak.
- **Tekrar eden olay `sensor_id + olay_zamani` ile ayıklanmaz:** IoT olayında kimlik alanı yok ve aynı sensör aynı `olay_zamani`
  için birden çok farklı ölçüm üretiyor olabilir. Bu yüzden tekrar = bütün alanları aynı olan satır. Veride gerçekten böyle satır
  var mı, Furkan sayar (aşağıda).

**Ozan → Reyhan**

- `is/akis_hatti.py` (commit `6318e04`) **test edilmedi**, yalnızca sözdizimi denetlendi. İlk deneme Docker'lı makinede olacak:
  Reyhan'ın makinesi, ya da Ozan'ın Docker'ı kurulunca (henüz kurulu değil).
- Akış ölçümleri (watermark, yeniden başlatma, Kafka durdurma) Spark + Kafka + üretici birlikte çalıştırır. Toplu iş
  ölçümleriyle aynı anda yapmayalım (README: aynı anda tek Spark işi, aksi hâlde bellek yetmez). Ölçüm sırasını Perşembe
  öğleden sonra konuşalım.
- [x] Reyhan — `kanit/ortam.png` ekran görüntüsü (yönerge Adım 2 görüntü istiyor; `ortam.txt` ek olarak kalır).

**Ozan → Furkan**

- [ ] Adım 3 veri sözlüğü: `olay_zamani, sensor_id, bolge, sicaklik, nem, titresim` + `sensorler.csv` (bolge, model, kurulum_yili).
- [ ] Adım 3 dört kusur için veriden birer örnek (çarpık anahtar, geç olay, tekrar, kirli kayıt) ve KVKK notu (kişiyi tanımlayan
  alan var mı, ne yapıyoruz).
- [ ] Adım 3 dört soru. İki akış sorusu için öneri: (1) son 10 dk'da hangi sensör eşiğin dışına çıktı, (2) hangi sensör sustu;
  farklı türde olduklarından yönergeye uyuyorlar. İki toplu soru henüz yok; yönergedeki örnekler: bölge bazında günlük desen,
  anomali sıklığı, sensör başına veri kaybı oranı (`sensorler.csv` ile join gerekir).
- [ ] Tekrar sayımı (Adım 6.5): "bütün alanları aynı" satırları say; ayrıca `sensor_id + olay_zamani` aynı ama değerleri farklı
  satır var mı bak, yukarıdaki kararın dayanağı bu.
- [x] (ölçüldü 22.15, bkz. en üst not) Z1: olay başına ortalama bayt, Reyhan'ın makinesinde ölçülecek (üretici JSON boyutu). Ölçmeden `60.000 × bayt × 86.400 ×
  1095` hesabı rapora girmesin.

**Ozan (bilgi)**

- Ozan'ın payı: Adım 7 bölümleme, 9 servis deposu, 11 akış hattı, 12 pano; Z0 ve Z11 ortak. Taslak kararlar (Z0 mimari şema,
  Z3 PACELC, Z6 erişim deseni) Ozan'da; ölçümlerle doğrulanınca rapora girer, istenirse buraya da taşınır.

---

## 9 Aralık Çar · 21.50 — Kit çalışıyor, senaryo kartı depoda

**Herkes**

- [x] Ozan · [x] Furkan — `git pull` yapın. Commit: `44a8317`.
- [ ] Ozan · [ ] Furkan — **Windows kullanıyorsanız:** kitin orijinal `docker-compose.yml`'inde `s3` kapsayıcısı hep
  `unhealthy` kalıyor ve `docker compose up -d` "dependency s3 failed to start" ile duruyordu. Sağlık kontrolünü
  `localhost` → `127.0.0.1` yaptık (neden: README §7 sonundaki "Grubumuzun kitte yaptığı değişiklikler" tablosu).
  `git pull` sonrası `docker compose up -d` doğrudan çalışmalı.
- [ ] Ozan · [ ] Furkan — **Docker Desktop açılırken** `initializing Inference manager … dockerInference` hatasıyla
  kapanırsa: Docker'ı kapatın, `%LOCALAPPDATA%\Docker\run` klasörünün adını değiştirin (ör. `run.eski`), yeniden açın.
- Senaryo kartı: `kanit/senaryo.txt` (grup `B221210068`, şablon `iot`). Kararlarınızı bu sayılara dayandırın:

  | Koşul | Değer | Kimi ilgilendirir |
  |---|---|---|
  | Ortalama hız | 60.000 ölçüm/s | Furkan (Z1), Ozan (Kafka bölüm sayısı, Z8) |
  | Tepe yük | ortalamanın 8 katı | Furkan (Z1), Ozan/Furkan (Z11 `--hiz` deneyi) |
  | Uyarı süresi | ≤ 30 s | Ozan (pencere + watermark, Z8) |
  | Geç veri | %15'i en fazla 10 dk geç | Ozan (watermark deneyi, Z8) |
  | Kayıp sınırı | hiçbir olay kaybolmamalı | Ozan (teslim garantisi — en fazla bir kez yetmez) |
  | Saklama | ham veri 1095 gün | Furkan (Z1 hacim hesabı) |
  | Servis sorgusu | p99 ≤ 50 ms | Ozan (Z6 servis deposu) |

  ⚠️ Uyarı süresi (30 s) ile "hiçbir olay kaybolmamalı + 10 dk geç veri" birbiriyle çelişiyor: 10 dakikalık
  watermark kaybı önler ama uyarıyı geciktirir. Yönerge hangisinden ödün verdiğimizin yazılmasını istiyor.

**Ozan**

- Senin `is/akis_hatti.py` taslağını aldım, ona dokunmadım; benim commit'im onun üstüne geldi, çakışma yok.

**Furkan**

- [x] `kanit/ortam.png` eklendi (22.15). ~~henüz yok — Reyhan ekran görüntüsünü alacak.~~ Rapor eki için `kanit/ortam.txt`'teki makine
  özelliklerini kullanabilirsin (MONSTER ABRA A5 · i7-11800H 8 çekirdek/16 iş parçacığı · 32 GB RAM, Docker'a
  15,5 GB · Windows 11 Pro · Docker 29.6.2 / WSL 2).
- Adım 6.5 (eksik alan / boş değer / tekrar sayıları) için gereken toplu veriyi sıradaki adımda üreteceğim;
  hazır olunca burada haber vereceğim.
