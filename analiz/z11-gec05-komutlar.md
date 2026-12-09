# Z11 — `--gec-orani 0.5` kırılma deneyi: komut sırası (Furkan)

Model: `analiz/adim11-komutlar.md` §2 (watermark deneyi, koşu 2) ile aynı düzen; fark: geç veri oranı **%50** (en çok 10 dk geç, kartın gecikme sınırı).
Komutlar ana makinede (Reyhan'ın PowerShell'i), kitin klasöründe çalışır. Aynı anda tek Spark işi: Ozan/Reyhan'ın başka deneyi çalışmasın; **sırayı Perşembe 16.30 Z11 diliminde diğerleriyle koordine edin**.
Ölçümler `a11_olc.py` ile `kanit/olcumler.csv`'ye kendiliğinden yazılır (etiket `gec-50`); elle sayı girmeyin. Saatler: Spark çıktısı UTC, Türkiye = UTC+3.

**Süre:** 25 dk üretim (1500 s; 12 dk'lık watermark pencereleri kapatmak için) + 5 dk hazırlık/ölçüm ≈ 30 dk.
`N` = Ozan'ın konu tasarımında seçtiği bölüm sayısı **[BEKLİYOR: N — Ozan — `kanit/olcumler.csv` adım 11 Z3]**.

## 0. Hazırlık

```powershell
git pull
docker compose ps                    # kafka ve s3 healthy olmalı
```

`http://localhost:4040` boş olmalı (başka Spark işi yok).

## 1. Sıfırla

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic sensorler
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic sensorler --partitions N
docker compose exec spark spark-submit is/a11_olc.py --temizle
```

(`--delete` konu yoksa hata verir, sorun değil.)

## 2. Terminal 2: akış işi (önce bunu başlatın)

Aynı işte iki tablo: B tablosu watermark 12 dk, deney tablosu 30 sn (A katmanının watermark'ı). Böylece aynı olaylar için "uzun ↔ kısa watermark" farkı görünür.

```powershell
docker compose exec spark spark-submit is/akis_hatti.py --katman b --cikti s3 --deney-watermark "30 seconds"
```

## 3. Terminal 1: üretici, olayların yarısı geç, 25 dk

```powershell
docker compose exec araclar python araclar/uretici.py --grup B221210068 --sablon iot --hiz 100 --sure 1500 --gec-orani 0.5 | Tee-Object kanit\uretici-gec-50.txt
```

(`--gec-en-fazla-dk` verilmez: kartın 10 dk sınırı geçerli.) Bitince son satırdaki **"gönderilen" sayısını** not edin.

## 4. Ölç

Üretici bitince 1–2 dk bekleyin, akış işini Ctrl+C ile durdurun, **sonra** ölçün (çıktıyı hem ekranda gösterip hem Z11 kanıt dosyasına yazın):

```powershell
docker compose exec spark spark-submit is/a11_olc.py --etiket gec-50 --gonderilen <üreticinin sayısı> | Tee-Object kanit\kirilma-deneyi-gec05.txt
```

`a11_olc.py` ayrıca `kanit/a11-gec-50.txt` dosyasını kendisi yazar ve satırları `olcumler.csv`'ye ekler.

## 5. Neye bakılacak (rapor Bölüm 11, satır 3)

Beklenti, **ölçümle doğrulanacak** (sonuç değildir):
- `[wm30]` tablosunda "eksik (sayıma girmeyen)" payı, geç olay oranına yakın ve %15'lik koşudan (`kart-15`) belirgin yüksek olmalı. `[wm12]` tablosunda "eksik" ≈ 0 olmalı (geç veri ≤ 10 dk < 12 dk).
- `gönderilen` ↔ `Kafka'daki mesaj` ↔ `tekil geçerli olay` farkı = üreticinin saymadığı tekrarlar (+ kirli kayıt). Açıklanacak.
- "fazla" > 0 ise: watermark'tan sonra gelen tekrar ayıklanamamış demektir (özellikle wm30); not edin.
- "yazım gecikmesi": wm12 tablosunda pencere sonundan ~12+ dk sonra; 30 s uyarı için kullanılamaz (uyarı A katmanından gelir).
- Not: 12 dk'lık tabloda ilk pencere ~13. dakikada kapanır; 25 dk'lık koşuda son ≈12 dk karşılaştırılmaz (rapora yazılacak).

Raporda her deneyde üç şeyi yazın: **ne gördük** (eksik %, hata), **neye bakınca gördük** (`kanit/a11-gec-50.txt`, Spark UI, `olcumler.csv` etiket `gec-50`), **gerçek sistemde ne yapardık** (watermark/ek katman, geç veriyi ayrı çıkışa yazma).

## 6. Toparla (bu depoya push yok; commit'i Reyhan/Ozan'la birlikte yapın)

Dosyalar: `kanit/uretici-gec-50.txt`, `kanit/kirilma-deneyi-gec05.txt`, `kanit/a11-gec-50.txt`, `kanit/olcumler.csv`.
Sonra `rapor/rapor.md` Bölüm 11 Tablo 8 satır 3'ün "Belirti" ve "Durum" hücrelerini gerçek sonuçla değiştirin; `[BEKLİYOR: Furkan — a11_olc.py --etiket gec-50]` etiketini kaldırın.
