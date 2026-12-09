# Ekip notları — Ozan ve Furkan'a iletilecekler

Reyhan'ın tarafında (depolama ve toplu hat · Z2, Z4, Z5, Z7) çıkan ve sizi ilgilendiren her şey buraya yazılır.
**En yeni not en üstte.** Okuyup gereğini yaptığınızda kutuyu işaretleyin ya da adınızı yazın.

Ana makine: Reyhan'ın bilgisayarı (özellikleri `kanit/ortam.txt`). Rapordaki bütün ölçümler bu makinede alınır.

---

## 9 Aralık Çar · 21.50 — Kit çalışıyor, senaryo kartı depoda

**Herkes**

- [ ] Ozan · [ ] Furkan — `git pull` yapın. Commit: `44a8317`.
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
