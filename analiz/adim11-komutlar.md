# Adım 11 — Perşembe 10 Aralık, ana makine (Reyhan): komut sırası

> **Güncelleme (10 Aralık akşam, Ozan):** bölüm sayısı **N = 6** (ölçüm: `kanit/a11-kafka-perf.txt`, Tablo 15), aşağıdaki `N` her yerde 6.
> §1 (perf testi) yapıldı; yeniden yapmayın. `akis_hatti.py` ve `a11_olc.py` ana makinede çalıştı (2 dk denemesi, `kanit/a11-deneme-2dk.txt`).
> `akis_hatti.py` artık A1 eşikleriyle başlar (`--esik-sicaklik 34.5 --esik-titresim 0.5`; eşiksiz görmek için `--tum-pencereler`).
> Komutların kısa hâli README "Adım 11 · Z8 akış hattı" bölümünde. Gerçek koşular (§2 kart-15 ve gec-30, §4, §5, §6) henüz yapılmadı.


Hazırlayan: Ozan. Komutlar Reyhan'ın PowerShell'inde, kitin klasöründe çalışır. Betikler **henüz çalıştırılmadı**
(Ozan'da Docker yok); ilk çalıştırmada hata çıkarsa çıktıyı `EKIP_NOTLARI.md`'ye yapıştırın, Ozan düzeltir.
Her ölçüm `kanit/olcumler.csv`'ye kendiliğinden yazılır; elle sayı girmeyin.

Genel kurallar
- Aynı anda tek Spark işi: ölçüm betiğini (`a11_olc.py`) akış işini **durdurduktan sonra** çalıştırın.
- Her koşudan önce konuyu silip yeniden oluşturun ve `a11_olc.py --temizle` çalıştırın; böylece Kafka'da yalnız o koşunun olayları kalır.
- Üreticinin son satırındaki "gönderilen" sayısını not edin (`--gonderilen` ister). Çıktıyı dosyaya da alın (`Tee-Object`).
- Saatler: Spark çıktısı UTC, Türkiye = UTC+3.

Zaman çizelgesi (toplam ≈ 3 saat; 13.30'da başlar)

| Saat | Bölüm | Süre |
|---|---|---|
| 13.30 | 0 Hazırlık + 1 Konu tasarımı (bölüm sayısı) | 20 dk |
| 13.50 | 2 Watermark deneyi, koşu 1 (kart oranı %15) | 30 dk |
| 14.20 | 2 Watermark deneyi, koşu 2 (`--gec-orani 0.3`) | 30 dk |
| 14.50 | 3 Ölçümleri toparla, `git push` | 10 dk |
| 15.30 | 4 Yeniden başlatma deneyi | 25 dk |
| 16.30 | 5 Z11: Kafka durdurma, 6 tepe yük | 60 dk |

---

## 0. Hazırlık

```powershell
git pull
docker compose ps                    # kafka ve s3 healthy olmalı
docker compose exec spark spark-submit is/dogrula_spark.py   # isteğe bağlı, ✅ görmek için
```

Spark'ta başka iş açık olmasın (`http://localhost:4040` boş olmalı).

## 1. Konu tasarımı (Adım 11.1, Z3/Z8)

Hesap (kartın hızı × ölçülen mesaj boyutu 142,5 bayt, `olcumler.csv`):

| | Olay/s | MB/s |
|---|---|---|
| Ortalama | 60.000 | 60.000 × 142,5 ≈ 8,6 |
| Tepe (8 kat) | 480.000 | 480.000 × 142,5 ≈ 68,4 |

Bir bölümün kaldırdığı hızı ölçün (tek düğüm, tek disk; gerçek kümede bu sayı farklı olur, raporda söyleyin):

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic perf-1 --partitions 1
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic perf-12 --partitions 12
# 3'er kez (ortancayı alın); çıktının son satırındaki records/sec ve MB/sec'e bakın
docker compose exec kafka /opt/kafka/bin/kafka-producer-perf-test.sh --topic perf-1  --num-records 2000000 --record-size 143 --throughput -1 --producer-props bootstrap.servers=localhost:9092 acks=all
docker compose exec kafka /opt/kafka/bin/kafka-producer-perf-test.sh --topic perf-12 --num-records 2000000 --record-size 143 --throughput -1 --producer-props bootstrap.servers=localhost:9092 acks=all
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic perf-1
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic perf-12
```

Karar formülü: `bölüm sayısı ≥ tepe MB/s ÷ (bir bölümün ölçülen MB/s'si × 0,7)` (0,7 = %30 pay); sonra
`a7_bolumleme.py` çıktısındaki "en yüklü bölüm / ortalama" oranıyla büyütün (anahtar `sensor_id`, 200 sensör).
Sonucu **EKIP_NOTLARI**'na ve `kanit/olcumler.csv`'ye (adim 11, Z3) yazın. Aşağıdaki komutlarda `N` = seçilen sayı.

Konuyu tasarımınızla oluşturun (üretici ilk çalıştığında 3 bölümle kendisi açmasın):

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic sensorler
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic sensorler --partitions 6
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic sensorler
```

Kısa not: `--delete` konu yoksa hata verir, sorun değil.

## 2. Watermark deneyi (Adım 11.4) — iki koşu: kart oranı ve `--gec-orani 0.3`

Tek işte iki watermark karşılaştırılır: B tablosu 12 dk (`--watermark-b` varsayılanı), deney tablosu 30 sn (A katmanının
watermark'ı). Böylece aynı olaylar için "uzun watermark" ↔ "kısa watermark" farkı görünür.
Her koşu **25 dk** üretir: 12 dk'lık watermark'ın pencereleri kapatması bu kadar sürer; kapanan pencereler (~13 dk'lık veri) ölçülür.

### Koşu 1 — kartın oranı (%15, en çok 10 dk geç)

```powershell
# (a) sıfırla
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic sensorler
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic sensorler --partitions 6
docker compose exec spark spark-submit is/a11_olc.py --temizle

# (b) Terminal 2: akış işi (önce bunu başlatın)
docker compose exec spark spark-submit is/akis_hatti.py --katman b --cikti s3 --deney-watermark "30 seconds"

# (c) Terminal 1: üretici, 25 dk (1500 s), çıktıyı dosyaya da yaz
docker compose exec araclar python araclar/uretici.py --grup B221210068 --sablon iot --hiz 100 --sure 1500 | Tee-Object kanit\uretici-kart-15.txt
```

Üretici bitince "gönderilen" sayısını not edin, akış işini Ctrl+C ile durdurun, sonra:

```powershell
docker compose exec spark spark-submit is/a11_olc.py --etiket kart-15 --gonderilen <üreticinin sayısı>
```

### Koşu 2 — geç veri %30

Aynı (a)–(c), yalnız üreticiye `--gec-orani 0.3` ekleyin ve dosya adını değiştirin:

```powershell
docker compose exec araclar python araclar/uretici.py --grup B221210068 --sablon iot --hiz 100 --sure 1500 --gec-orani 0.3 | Tee-Object kanit\uretici-gec-30.txt
docker compose exec spark spark-submit is/a11_olc.py --etiket gec-30 --gonderilen <üreticinin sayısı>
```

Çıktı: `kanit/a11-kart-15.txt`, `kanit/a11-gec-30.txt` + `olcumler.csv`. Bakılacaklar:
- `wm12` tablosunda "eksik" ≈ 0 olmalı (watermark 12 dk, geç veri ≤ 10 dk). `wm30`'da eksik, geç olay oranına yakın çıkmalı. **Beklenti, ölçümle doğrulanacak.**
- `gönderilen` ↔ "Kafka'daki mesaj" ↔ "tekil geçerli olay" farkı = üreticinin saymadığı tekrarlar (+ kirli kayıt). Yönergenin istediği "bu farkı açıklayın" tam budur.
- "yazım gecikmesi": 12 dk'lık tabloda pencere sonundan ~12+ dk sonra yazılır → bu tablo 30 sn'lik uyarı için kullanılamaz; uyarı A katmanından gelir (Adım 11.3'teki ödün).
- "fazla" > 0 ise: watermark'tan sonra gelen bir tekrar ayıklanamamış demektir (özellikle wm30). Not edin.

## 3. Toparla

```powershell
git add kanit is analiz EKIP_NOTLARI.md
git commit -m "Adim 11: watermark deneyi (kart %15 ve %30)"
git pull --ff-only
git push
```

## 4. Yeniden başlatma deneyi (Adım 11.5–6) — 15.30

Amaç: iş yarıda ölürse olay kaybolur mu, iki kez sayılır mı? Pencereler kısa sürede kapansın diye bu deneyde
watermark ve geç veri kısaltılır (teslim garantisi geç veriden bağımsız; raporda bunu belirtin).

```powershell
# (a) sıfırla
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic sensorler
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic sensorler --partitions 6
docker compose exec spark spark-submit is/a11_olc.py --temizle

# (b) Terminal 2: akış işi, 3 dk watermark
docker compose exec spark spark-submit is/akis_hatti.py --katman b --cikti s3 --watermark-b "3 minutes"

# (c) Terminal 1: üretici 12 dk, geç veri en çok 2 dk
docker compose exec araclar python araclar/uretici.py --grup B221210068 --sablon iot --hiz 100 --sure 720 --gec-en-fazla-dk 2 | Tee-Object kanit\uretici-yeniden-baslatma.txt
```

1. Üretici başladıktan **yaklaşık 5 dk sonra**, ve ilk `Delta` yazımları olduktan sonra, işi sertçe öldürün (Ctrl+C değil, çöküşü taklit eder):
   ```powershell
   docker compose exec spark pkill -9 -f SparkSubmit
   ```
   `pkill` yoksa: `docker compose kill spark` (kapsayıcıyı öldürür) ve ardından `docker compose up -d spark`.
   Terminal 2'deki iş kapanır. Üretici çalışmaya devam eder (olaylar Kafka'da birikir).
2. **~1 dk bekleyin**, sonra **aynı komutu** yeniden çalıştırın (b). `--baslangic` vermeyin: yeniden başlatmada checkpoint'ten devam eder.
3. Üretici bitince 1–2 dk bekleyip işi Ctrl+C ile durdurun, ölçün:
   ```powershell
   docker compose exec spark spark-submit is/a11_olc.py --etiket yeniden-baslatma --gonderilen <sayı> --tablo b=s3a://islenmis/akis/iot_dogruluk/
   ```
4. Beklenen sonuç (kanıt `kanit/a11-yeniden-baslatma.txt`): "eksik" = 0 (kayıp yok), "fazla" = 0 ve "aynı pencere iki kez yazılmış" = 0 (çift sayım yok).
   Delta sürüm sayısı ve `DESCRIBE HISTORY` çıktısını da ekleyin. Teslim garantisi cümlesi (Adım 11.6) bu sonuca göre yazılır:
   checkpoint (offset) + Delta'nın yığın başına atomik commit'i + tekrar ayıklama → "tam bir kez" ancak bu üçü sonucu doğrularsa.
5. İsteğe bağlı karşı deney (en az bir kez/en fazla bir kez farkını göstermek için): checkpoint'siz yeniden başlatma
   (`a11_olc.py --temizle` ile checkpoint'i sil, işi `--baslangic latest` ile başlat) → kaybı göster. Zaman yoksa atlayın.

## 5. Z11 — Kafka'yı durdurma (kırılma deneyi)

Akış işi (`--katman b --cikti s3`) ve üretici (`--hiz 100 --sure 600`) çalışırken:

```powershell
docker compose stop kafka
# 60 sn bekleyin; üretici ve Spark çıktısındaki hataları kopyalayın (kanit/kirilma-kafka.txt)
docker compose start kafka
# 2-3 dk bekleyin: üretici toparlandı mı, iş devam etti mi?
```

Sorular: üretici durduğu sürede olay üretmeye devam etti mi, gönderilemeyenler ne oldu (kayıp mı)? İş kendiliğinden toparlandı mı, elle başlatmak gerekti mi?
Sonra `a11_olc.py --etiket kafka-durdurma --gonderilen <sayı> --tablo b=s3a://islenmis/akis/iot_dogruluk/` ile "eksik" ölçün. Tek düğüm/tek kopya olduğu için (README §9) veri kaybı da mümkündür; sonucu olduğu gibi yazın.

## 6. Tepe yük

Akış işi çalışırken üretici `--hiz`'ını artırarak (200 → 500 → 1000 → 2000, her biri 60 sn) Spark UI'da (`http://localhost:4040` → Structured Streaming)
"input rate" ile "process rate" eşitliğinin bozulduğu hızı bulun: iş yetişemiyorsa yığın süresi tetik aralığını (30 sn) aşar.
Bulunan hız, kartın 60.000/s'sinin kaç katı küçük olduğunu (ölçek çarpanı) rapora yazmak için gerekli. Sonucu `olcumler.csv`'ye elle değil, `olcum_yaz` ile
eklenmesi için Ozan'a bildirin (ölçüm değerlerini ekip notuna yazın).
