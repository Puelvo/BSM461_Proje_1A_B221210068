# Ekip notları — Ozan ve Furkan'a iletilecekler

Reyhan'ın tarafında (depolama ve toplu hat · Z2, Z4, Z5, Z7) çıkan ve sizi ilgilendiren her şey buraya yazılır.
**En yeni not en üstte.** Okuyup gereğini yaptığınızda kutuyu işaretleyin ya da adınızı yazın.

Ana makine: Reyhan'ın bilgisayarı (özellikleri `kanit/ortam.txt`). Rapordaki bütün ölçümler bu makinede alınır.

---

## 9 Aralık Çar · 21.55 — Ozan: akış tasarımı, kararlar ve herkesten beklenenler

**Herkes**

- [ ] Reyhan · [ ] Furkan — **Şablon IoT** (`--sablon iot`, Kafka konusu `sensorler`). Reyhan'ın senaryo kartı IoT için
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
- [ ] Reyhan — `kanit/ortam.png` ekran görüntüsü (yönerge Adım 2 görüntü istiyor; `ortam.txt` ek olarak kalır).

**Ozan → Furkan**

- [ ] Adım 3 veri sözlüğü: `olay_zamani, sensor_id, bolge, sicaklik, nem, titresim` + `sensorler.csv` (bolge, model, kurulum_yili).
- [ ] Adım 3 dört kusur için veriden birer örnek (çarpık anahtar, geç olay, tekrar, kirli kayıt) ve KVKK notu (kişiyi tanımlayan
  alan var mı, ne yapıyoruz).
- [ ] Adım 3 dört soru. İki akış sorusu için öneri: (1) son 10 dk'da hangi sensör eşiğin dışına çıktı, (2) hangi sensör sustu;
  farklı türde olduklarından yönergeye uyuyorlar. İki toplu soru henüz yok; yönergedeki örnekler: bölge bazında günlük desen,
  anomali sıklığı, sensör başına veri kaybı oranı (`sensorler.csv` ile join gerekir).
- [ ] Tekrar sayımı (Adım 6.5): "bütün alanları aynı" satırları say; ayrıca `sensor_id + olay_zamani` aynı ama değerleri farklı
  satır var mı bak, yukarıdaki kararın dayanağı bu.
- [ ] Z1: olay başına ortalama bayt, Reyhan'ın makinesinde ölçülecek (üretici JSON boyutu). Ölçmeden `60.000 × bayt × 86.400 ×
  1095` hesabı rapora girmesin.

**Ozan (bilgi)**

- Ozan'ın payı: Adım 7 bölümleme, 9 servis deposu, 11 akış hattı, 12 pano; Z0 ve Z11 ortak. Taslak kararlar (Z0 mimari şema,
  Z3 PACELC, Z6 erişim deseni) Ozan'da; ölçümlerle doğrulanınca rapora girer, istenirse buraya da taşınır.

---

## 9 Aralık Çar · 21.50 — Kit çalışıyor, senaryo kartı depoda

**Herkes**

- [x] Ozan · [ ] Furkan — `git pull` yapın. Commit: `44a8317`.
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

- [ ] `kanit/ortam.png` henüz yok — Reyhan ekran görüntüsünü alacak. Rapor eki için `kanit/ortam.txt`'teki makine
  özelliklerini kullanabilirsin (MONSTER ABRA A5 · i7-11800H 8 çekirdek/16 iş parçacığı · 32 GB RAM, Docker'a
  15,5 GB · Windows 11 Pro · Docker 29.6.2 / WSL 2).
- Adım 6.5 (eksik alan / boş değer / tekrar sayıları) için gereken toplu veriyi sıradaki adımda üreteceğim;
  hazır olunca burada haber vereceğim.
