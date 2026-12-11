<!-- RAPOR İSKELETİ · BSM 461 · grup B221210068 · taslak (9 Aralık 2026) · hazırlayan: Furkan (Claude Code yardımıyla)
     Kural: her sayının yanında kaynak dosya var. Ölçülmemiş yer: **[BEKLİYOR: ne — kimden — hangi betik]**.
     Teslim öncesi: tüm BEKLİYOR etiketleri kalkmalı (grep BEKLİYOR rapor/rapor.md). Hedef: ≤25 sayfa (ekler hariç). -->

# 1. Kapak

**BSM 461 Büyük Veriye Giriş · Dönem Projesi**

**Tablo 1 — Kapak bilgileri**

| Alan | Değer |
|---|---|
| Grup kodu | B221210068 (üç üyenin en küçük öğrenci numarası) |
| Şube | **1A** (ekip kararı, 10 Aralık). Depo adı `BSM461_Proje_1A_B221210068`; teslim dosyaları `BSM461_Proje_1A_B221210068.pdf` ve `BSM461_Proje_1A_B221210068_sunum.pdf` |
| Şablon | 3 — IoT sensör telemetrisi ve anomali (`--sablon iot`, Kafka konusu `sensorler`) |
| Üyeler | Didem Reyhan Akan (B231210002) · Ozan Aydoğan (B221210068) · Furkan Bağcı (B231210090) |
| Kod deposu | https://github.com/Puelvo/BSM461_Proje_1A_B221210068 |
| Teslim etiketi / commit | `teslim` → **[BEKLİYOR: `git rev-parse teslim` çıktısı, 11 Aralık 23.59'dan önce — Herkes]** |
| Ölçüm makinesi (ana) | MONSTER ABRA A5 · i7-11800H 8 çekirdek/16 iş parçacığı · 32 GB RAM (Docker'a 15,5 GB, 16 CPU) · Windows 11 Pro · Docker 29.6.2 / WSL 2 (`kanit/ortam.txt`); resmi ölçümler (Reyhan) |
| Ölçüm makinesi (ikinci) | Furkan · i7-12700H 20 iş parçacığı · 16 GB RAM (Docker'a 7,6 GB) · Windows 11 Pro; yalnızca geç veri %50 deneyi (`kanit/a11-gec-50.txt`), bellek hatası (`kanit/kirilma-deneyi-bellek.txt`) ve `a6_kirli` doğrulama kopyası (`kanit/a6-kirli-furkan.txt`) |

**Tablo 2 — Senaryo kartı** (`kanit/senaryo.txt`, `senaryo.py --grup B221210068 --sablon iot` çıktısı)

| Koşul | Değer |
|---|---|
| Ortalama hız | 60.000 ölçüm/s |
| Tepe yük | en yoğun saatte ortalamanın 8 katı (480.000 ölçüm/s) |
| Uyarı süresi | akış sorusunun cevabı en geç 30 s |
| Geç veri | olayların %15'i en fazla 10 dk geç |
| Kayıp sınırı | sayıma girmeyen (geç kalıp atılan) hiçbir olay olmamalı |
| Saklama | ham veri 1095 gün |
| Servis sorgusu | p99 ≤ 50 ms |

Not: kartın koşulları birbiriyle çelişir (30 s uyarı ↔ sıfır kayıp + 10 dk geç veri); ödünleşim Bölüm 8'de.

---

# 2. Özet

**Sistem.** 200 sensörün (7 bölge) sıcaklık, nem ve titreşim ölçümünü Kafka → Spark Structured Streaming ile işleyen, toplu tarafta S3 (SeaweedFS) üzerinde Parquet/Delta ile saklayan iki hatlı (hız + doğruluk) bir telemetri sistemi. Tek bilgisayarda Docker ile çalışır (kit [2]; sadeleştirmeler Bölüm 3 ve 11'de).

**Dört soru** (Adım 3, yönerge [1]):

**Tablo 3 — Dört soru**

| # | Tür | Soru | Nerede cevaplanıyor |
|---|---|---|---|
| A1 | Akış | Hangi sensör son 10 dakikada eşiğin dışına çıktı? (uyarı, ≤30 s) | `is/akis_hatti.py` A katmanı, `a_uyari` sorgusu (Bölüm 8) |
| A2 | Akış | Hangi sensör sustu (son görülme anı çok eski)? | `a_sensor_sagligi` sorgusu (Bölüm 8) |
| T1 | Toplu | Bölge bazında günün saatine (Türkiye saati) göre ortalama sıcaklık ve titreşim deseni nedir? (7 bölge × 24 saat = 168 satır) | `is/toplu_is.py`, `analiz/sonuc_t1_bolge_saat.csv` (Bölüm 7, 10) |
| T2 | Toplu | Sensör başına (ve model başına) anomali sıklığı nedir? Anomali: ölçüm, sensörün kendi ortalamasından 3σ'dan fazla uzakta (sıcaklık ya da titreşim). 200 satır | `is/toplu_is.py`, `analiz/sonuc_t2_sensor_anomali.csv` (Bölüm 7, 10) |

Akış soruları farklı türde (eşik aşımı ↔ sessizlik), toplu sorular farklı türde (zaman deseni ↔ sensör/model kalitesi); birbirinin tekrarı değil. T2'nin anomali tanımı A1'in eşiği için de kaynak olabilir (sabit eşik bölgeler arasında işe yaramaz: bölge ortalamaları 11,3–29,0 °C, `kanit/a1-esik.txt`).
**A1 eşikleri veriden seçildi** (`analiz/a1_esik.py` → `kanit/a1-esik.txt`, ölçüm). Kodla aynı biçimde 1 dk sensör penceresinin en büyük değerine genel eşik uygulandı; doğruluk T2'nin 3σ anomali pencerelerine göre ölçüldü, kural: sensör-gün başına ≤ 1 yanlış uyarı, sonra en yüksek duyarlılık. **Titreşim > 0,5:** 11.454 anomali penceresinin hepsi, yanlış uyarı yok (kesinlik 1,000, duyarlılık 1,000; 818,5 uyarı/gün). **Sıcaklık > 34,5 °C:** kesinlik 0,805, duyarlılık 0,917; ama uyarıların %32'si Güneydoğu'dan (eşit payı ≈ %14, orada kesinlik 0,405), çünkü bölge ortalamaları 11,3–29,0 °C. Bölge başına eşik bu sapmayı gideriyor (ör. Doğu Anadolu 19,5 °C, Güneydoğu 36,5 °C); kod tek genel eşik aldığı için sıcaklık ikincil uyarıdır. **Nem için eşik verilmedi:** veride nem anomalisi yok; kuralın seçtiği 71'in uyarılarının %100'ü Doğu Anadolu'dan, duyarlılık 0,075. Çalıştırma: `--esik-sicaklik 34.5 --esik-titresim 0.5`. **[BEKLİYOR: "son 10 dk" tanımının koda uyumu (kodda 1 dk pencere, tetik 10 s) — Ozan]**

**En önemli üç bulgu:**
1. Anomali fazlası modelden değil 10 sensörden geliyor: `sensor-060`…`sensor-069` %2,40 (tek tek %2,33–2,51); TX-200'ün kalan 14 sensörü %0,29 ile diğer modellerle aynı düzeyde. Model düzeyinde TX-200 %1,17, diğer dört model %0,29–0,30 görünür, ama bu bileşim etkisidir (`analiz/grafik_bulgulari.md`; `kanit/olcumler.csv` T2 satırları; `analiz/sonuc_t2_sensor_anomali.csv`).
2. `sensor_id` hacim bakımından çarpık değil (en büyük/medyan 1,02), ama Kafka bölümlemesinde bölüm sayısı arttıkça dengesizlik büyüyor (crc32: 1,09 → 1,22 → 1,35; 3/6/12 bölüm) (`kanit/a7-bolumleme.txt`).
3. Geç veri %50 iken A katmanının 30 s watermark'ı olayların %46,11'ini (66.392 / 144.000) sayıma sokmuyor; 12 dk watermark %0 kaçırıyor ama sonuç pencere sonundan ortanca 780 s sonra yazılıyor (30 s'lik katmanda 90 s). Yani 30 s uyarı ile sıfır kayıp birlikte sağlanamıyor (`kanit/a11-gec-50.txt`, `kanit/kirilma-deneyi-gec05.txt`; tek koşu; kartın %15'lik koşusu Tablo 17'de: 30 s'lik katmanda %13,96 kayıp; Tablo 23 satır 3).

---

# 3. Mimari (Z0)

![Omurga şeması: kurulan sistem, bileşenler ve sürümleri](../kanit/mimari.png)

**Şekil 1 — Omurga şeması (kurulan sistem).** Her kutuda rol, ürün ve sürüm, bizim ayarımız; oktaki numara Tablo 4'ün satırıdır. Mavi oklar akış hattı, turuncu oklar toplu hat. Kesik ok (A katmanından MongoDB'ye) tasarımdır, kodlanmadı: A katmanının uyarısı bugün konsola yazılıyor. Kaynak dosya `kanit/mimari.svg`, üreten betik `analiz/mimari_ciz.py`; sürümler çalışan kapsayıcılardan ve `spark-defaults.conf`'tan okundu. Sunumun ilk slaydı bu şemadır.

**Tablo 4 — Garanti tablosu (Z0).** Satır numarası Şekil 1'deki ok numarasıdır. Denenmeyen hücreler Tablo 23'deki gibi "Denenmedi — beklenen" diye işaretli; beklenti ölçüm gibi sunulmaz.

| # | Ok | ① Kaç kopya? | ② Sıra garantisi | ③ Ağ bölünürse |
|---|---|---|---|---|
| 1 | Olay kaynağı → toplama (`uretici.py` içinde) | yok: kaynak ve üretici istemcisi aynı süreç | sensör başına üretim sırası | Kitte ağ yok (aynı süreç). Gerçek sistemde sensör ya da ağ geçidi yerel tampon tutmalı; yoksa bölünme süresince olay kaybolur ve kartın "hiçbir olay kaybolmamalı" koşulu bozulur |
| 2 | Toplama → Kafka | kitte 1 (RF=1); üretimde 3, `min.insync.replicas=2` | bölüm içinde `sensor_id` anahtarıyla sıralı; bölümler arası yok; idempotent üretici yeniden denemede bölüm içi sırayı korur ve çift yazmaz | **Denendi (60 s Kafka durdurma, Tablo 23 satır 1):** üretici durmadı; librdkafka bağlantı hatalarını yazıp olayları bellekte tuttu, Kafka dönünce gönderdi: gönderilen 59.190 + 119 tekrar = Kafka'daki 59.309 mesaj, **kayıp 0**. Sınır: `message.timeout.ms` varsayılanı (5 dk) aşılırsa teslim hatası verir ve olay kaybolur; daha uzun kesinti denenmedi (`kanit/kirilma-deneyi-kafka.txt`) |
| 3 | Kafka → akış işleme (Spark) | 1 (tek düğüm, RF=1) | bölüm içi sıra; bölümler arası yok. Sırasız gelen olayı watermark tolere eder (A 30 s, B 12 dk) | **Denendi (Tablo 23 satır 1 ve 7):** kesinti sırasında başlayan yığın Kafka'yı bekler; Kafka 60 s içinde dönerse yığın gecikmeli tamamlanır ve iş sürer (2. deneme: yığın 71 s, sonraki yığın biriken 8.870 olayı işledi), dönmezse 60 s sonra `TimeoutException` ile iş düşer (1. deneme). Her iki durumda yeniden başlatınca checkpoint'teki ofsetten devam eder (`s3a://islenmis/_checkpoint/iot_dogruluk/`): kesintiyi kapsayan 41.401 olayda eksik 0, fazla 0; `kill -9` deneyinde 54.312 olayda eksik 0, fazla 0 |
| 4 | Akış (B katmanı) → S3/Delta | 1 (tek düğüm S3) | Delta commit sırası (sürüm numarası); her mikro yığın tek commit, checkpoint'teki ofsetle eşleşir | Toplu yazmayla denendi: S3'e ulaşılamazsa yazma görevleri bekler; ≈83 s'lik kesintide iş kendini toparladı, ≈111 s'de düştü. Her iki durumda Delta son commit'te tutarlı kaldı (Tablo 23 satır 2, `kanit/kirilma-deneyi-s3-*.txt`) |
| 5 | Olay kaynağı → S3 ham (toplu üretim, `uretici.py --toplu`) | 1 (tek düğüm S3) | gerekmez: gün başına dosya (`tarih=…/`), toplu olarak okunur | **Denenmedi — beklenen:** yükleme hata verir. Üretici önce o şablonun eski nesnelerini siler, sonra yazar; yarıda kalan üretim eksik ham veri bırakır. Komut yeniden çalıştırılır: aynı grup kodu aynı veriyi üretir (idempotent) |
| 6 | S3 ham → toplu işleme (Spark) | 1 | yok (toplu iş) | Okuma da aynı S3 istemcisinden geçer (deneyde okuma ve yazma aynı aşamadaydı; hata yazmada görüldü). İş düşerse yeniden çalıştırılır: girdi değişmez, çıktı Delta'ya `overwrite` olduğu için yeniden çalıştırmak güvenlidir (idempotent) |
| 7 | Toplu işleme → servis deposu (MongoDB) | kitte 1 (tek `mongod`); üretimde 3 üyeli replika kümesi, yazma `w: "majority"` | gerekmez: her belgenin doğal `_id`'si var (`sensor-148\|2026-12-06T07`), aynı saat yeniden yazılırsa üzerine yazılır | Denenmedi. Kitte tek düğüm: bağlantı kopunca yükleme hata verir, yeniden çalıştırmak güvenli (koleksiyon silinip yeniden yazılır, idempotent; Bölüm 9.1) |
| 8 | Servis deposu → sunum (pano) | 1 (`analiz/pano.html`) | her üretim tam bir anlık görüntü; dosya tek adımda değiştirilir, yarım sayfa okunmaz | **Denenmedi — beklenen:** MongoDB'ye ulaşılamazsa `pano.py` hata ile durur, tarayıcı son başarılı panoyu göstermeye devam eder (sayfadaki "pano üretildi" saati eskir) |

**Tablo 5 — Kitin tek bilgisayar sadeleştirmeleri ve üretimde olması gereken** (kit [2], `README.md` §8)

| Kit | Üretimde |
|---|---|
| Kafka tek düğüm, RF=1: düğüm ölürse veri gider | 3 düğüm, RF=3, `min.insync.replicas=2` |
| S3 tek düğüm, çoğaltma yok | çoğaltmalı / silme kodlamalı nesne deposu |
| Spark `local[*]`: sürücü ve yürütücü aynı süreçte | kümede ayrı yürütücüler |
| Elasticsearch tek düğüm, replika 0 (şablon 3'te kullanılmıyor) | — |
| MongoDB tek `mongod` (replika kümesi yok) | 3 üyeli replika kümesi, `w: "majority"`; büyürse `{sensor_id: "hashed"}` ile shard (Bölüm 9.1) |
| Güvenlik kapalı (şifre/TLS yok) | kimlik doğrulama + TLS + ağ ayrımı |

**Sürümler** (`kanit/surumler.txt`: çalışan kapsayıcılardan ve `spark-defaults.conf`'tan, 10.12.2026): Apache Kafka 4.0.0 (KRaft) · SeaweedFS 4.48 · Apache Spark 3.5.3 (Scala 2.12, Java 17) · Delta Lake 3.2.1 (`delta-spark_2.12`) · hadoop-aws 3.3.4 · spark-sql-kafka 3.5.3 · MongoDB 7.0.50 · confluent-kafka / librdkafka 2.6.1 · pymongo 4.10.1 · Python 3.12.16 (`araclar`). Docker Desktop ve makine: Tablo 1.

---

# 4. Ölçek ve eşik kararı (Z1)

Hesap betiği: `analiz/z1_olcek.py`; çıktı: `kanit/z1-olcek.txt`. Girdiler `kanit/olcumler.csv` (ölçüm) ve `kanit/senaryo.txt` (kart).

**Tablo 6 — Hacim (1×, senaryo kartı)** (kaynak: `kanit/z1-olcek.txt`)

| Büyüklük | Değer | Birim | Kaynak |
|---|---|---|---|
| Ortalama hız | 60.000 | olay/s | senaryo kartı |
| Olay/gün | 5.184.000.000 | olay/gün | hesap: 60.000 × 86.400 |
| Olay başına boyut (S3'teki JSONL) | 143,5 | bayt/olay | olcumler.csv "JSON olay başına bayt" |
| Olay başına boyut (Kafka mesajı) | 142,5 | bayt/olay | olcumler.csv "Kafka mesajı (üretici JSON) ortalama boyut" |
| Ham JSON/gün | 744,10 | GB/gün | hesap |
| Ham JSON, 1095 gün | 814,79 TB (741,05 TiB) | | hesap |
| Parquet zstd, 1095 gün (÷11,7482) | 69,35 TB (63,08 TiB) | | hesap; oran: olcumler.csv "Parquet zstd sıkıştırma oranı" |
| Kafka alım hızı, ortalama / tepe | 8,55 / 68,40 MB/s | | hesap (142,5 bayt × 60.000 / 480.000) |
| Tepe olay hızı | 480.000 | olay/s | hesap |

**Hangi bayt değeri?** Diskte saklanan ham veri için S3'teki JSONL boyutu (143,5 bayt/olay, satır sonu dahil, 3.000.000 olay); Kafka alım hızı için Kafka'daki mesaj boyutu (142,5 bayt, 7.435 mesaj). İkisi %1'den az farklı; her hesapta hangisinin kullanıldığı kaynağıyla yazılıdır.

**Tepe mi ortalama mı?** Tasarım ayrımı:
- **Alım ve akış katmanı tepeye göre** (8× = 480.000 olay/s, 68,40 MB/s) boyutlanır. Gerekçe: kartın 30 s uyarı sınırı tepe saatte de geçerli; kapasite ortalamaya göre kurulursa tepede kuyruk birikir (tüketici gecikmesi) ve uyarı 30 s'yi aşar; kayıp sınırı da kuyruğun taşmamasını gerektirir.
- **Depolama ortalamaya göre** boyutlanır: toplam hacmi günlük olay sayısı belirler; kartta "en yoğun saatte 8×" yalnızca günün bir diliminden söz ettiği için günlük toplam ortalamaya yakın kalır (varsayım). Toplu veride en yoğun saat/ortalama 1,03 (`kanit/a7-bolumleme.txt`): zamansal tepe toplu veride yok, tepe üreticinin `--hiz` ayarıyla verilir.
- Alternatif: ortalamaya göre boyutla, tepeyi kuyrukta erit. Ucuz ama 30 s sınırını bozar; reddedildi.

**Tek makine mi dağıtık mı?** H1 ders notunun tek-makine bantları (H1 ders notu §7 [3]) ile karşılaştırma. Hız referansları H1 ders notu §5 [3]: HDD 200, SATA SSD 550, NVMe 5.000 MB/s; 1 Gb/s ağ 125, 10 Gb/s ağ 1.250 MB/s. Hacimler `kanit/z1-olcek.txt`. Sonuçlar "hesap"tır, ölçülmemiştir.

**Tablo 7 — Hacim ↔ H1 §7 tek-makine bantları** (hesap)

| Veri | Hacim | H1 §7 bandı | Sonuç |
|---|---|---|---|
| Bir günlük ham JSON | 744,10 GB | 500 GB – birkaç TB: "tek sunucuda mümkün ama zorlanır" | tek gün bile bu bantta (hesap) |
| 1095 gün Parquet zstd | 69,35 TB | birkaç TB üstü, sürekli büyüyen | dağıtık |
| 1095 gün ham JSON | 814,79 TB | birkaç TB üstü, sürekli büyüyen | dağıtık |

Okuma süresi (hesap, hacim ÷ hız): 69,35 TB = 69.350.000 MB ÷ 5.000 MB/s (NVMe) = 13.870 s ≈ 3,9 saat; ÷ 200 MB/s (HDD) = 346.750 s ≈ 4,0 gün; ÷ 125 MB/s (1 Gb/s ağ) = 554.800 s ≈ 6,4 gün; ÷ 1.250 MB/s (10 Gb/s ağ) = 55.480 s ≈ 15,4 saat. Ham 814,79 TB'ı bir NVMe ile okumak 162.958 s ≈ 1,9 gün sürer. Tek NVMe'ye de sığmaz; hız sorunundan önce kapasite sorunu vardır.

Alım hızı (hesap, tepe MB/s ÷ cihaz hızı): 1×: 68,40 ÷ 125 = %54,7 (tek 1 Gb/s bağın yarısından fazlası), ÷ 200 = %34 (HDD). 10×: 684 MB/s > 125 (1 Gb/s), > 200 (HDD), > 550 (SATA SSD); 10 Gb/s ağ ve NVMe'ye hâlâ sığar (684 < 1.250). 100×: 6.840 MB/s > 5.000 (NVMe) ve > 1.250 (10 Gb/s): tek düğümün yazma ve ağ sınırı aşılır.

Sonuç: ilk tıkanma depolama kapasitesi ve saklama süresidir (1×'te bile); tek düğümün yazma/ağ sınırı 10×'te (SATA SSD ve 1 Gb/s) ve 100×'te (NVMe) devreye girer. Not: H1 ders notuna göre 1 GB CSV bellekte 3-5× yer tutar, bu yüzden bir günlük 744 GB'ın tek makine belleğinde işlenmesi de beklenmez. Karar: ham veri için dağıtık nesne deposu, alım için çok bölümlü Kafka kümesi; tek makine yalnızca ölçek küçültülmüş sınama içindir.
**İlk tıkanan bileşen (hesaba dayalı tahmin):** depolama kapasitesi (63 TiB Parquet, yıllar boyu büyür). İşlem tarafında tepe 480.000 olay/s için gereken yürütücü sayısı kitte ölçülemedi: tepe yük deneyinde (Tablo 23 satır 4, `kanit/kirilma-deneyi-tepe.txt`) tek Spark işi denenen en yüksek giriş hızında (4.621 olay/s) bile yetişti: işlem hızı 9.489 olay/s, yığın süresi 14,6 s (tetik 30 s). Yani kitin "yetişemiyor" noktası bu hızın üstünde; elimizdeki yalnız bir alt sınır: kartın ortalaması (60.000/s) bunun ≈13 katı, tepesi ≈104 katı. Yığın süresi 200'den 4.621 olay/s'ye 12–15 s arasında kaldı; süreyi satır sayısı değil yığın başına sabit iş (Delta commit, durum deposu) belirliyor, bu yüzden doğrusal yürütücü hesabı yapmıyoruz.

**Tablo 8 — 10× ve 100×** (`kanit/z1-olcek.txt`)

| Büyüklük | 1× | 10× | 100× |
|---|---|---|---|
| Ortalama hız (olay/s) | 60.000 | 600.000 | 6.000.000 |
| Tepe hız (olay/s) | 480.000 | 4.800.000 | 48.000.000 |
| Kafka alım, tepe (MB/s) | 68,40 | 684,00 | 6.840,00 |
| Ham JSON, 1095 gün (TiB) | 741,05 | 7.410,50 | 74.105,03 |
| Parquet zstd, 1095 gün (TiB) | 63,08 | 630,78 | 6.307,78 |

Mimari değişim (gerekçeli öneri; hesaptan çıkarım, ölçülmemiş):
- **10×:** tek Kafka düğümü yerine çok düğümlü küme; bölüm sayısı hız ÷ bölüm başı kapasiteyle artar (Bölüm 6); ham veri çok düğümlü nesne deposunda; toplu işler kümede.
- **100×:** tepe alım ≈6,8 GB/s; bölgesel kümeler ve uçta ön toplama (sensör ağ geçidinde dakikalık özet) düşünülür; ham JSON yerine doğrudan sütunlu biçim; sıcak/soğuk katmanlı saklama. **Ön toplama (ölçüm;** `is/a4_on_toplama.py`, `kanit/a4-on-toplama.txt`**):** toplu verimizde 1 dk'lık sensör özeti satırı yalnız 1,42 kat azaltıyor (2.992.700 → 2.108.042 satır); Parquet zstd boyutu 1,04 kat (30,22 → 29,01 MiB). Neden: veri seyrek, 200 sensör × 20.160 dakikada hücre başına 0,742 olay. Kart hızında sensör×dakika başına olay = 3.600.000 ÷ sensör sayısı (hesap; kart sensör sayısını vermiyor): 10.000 sensörde satır en çok ≈360 kat azalır. Bedel: olay başına 3σ anomali (T2) özetten hesaplanamaz; ham verinin kısa süreli kopyası gerekir.

---

# 5. Depolama (Z2, Z4, Z7)

## 5.1 Dosya biçimi (Z2)

Veri: 3.000.000 olay, 14 gün, 410,67 MiB JSON. Sorgu: sensör başına ortalama sıcaklık. Süreler 3 turun ortancası (`kanit/a6-bicim.txt`, `olcumler.csv` adım 6, Z2). Makine: Bölüm 1.

**Tablo 9 — JSON ↔ Parquet kodekleri**

| Biçim | Boyut (MiB) | JSON ÷ biçim (kat) | Yazma (s) | Sorgu (s) | JSON ÷ sorgu (kat) |
|---|---|---|---|---|---|
| JSON | 410,67 | 1 | — | 1,596 | 1 |
| Parquet snappy | 40,26 | 10,20 | 6,73 | 0,2965 | 5,38 |
| **Parquet zstd (seçilen)** | 34,96 | 11,75 | 6,38 | 0,2824 | 5,65 |
| Parquet gzip | 34,87 | 11,78 | 6,53 | 0,3335 | 4,79 |

**Ne yaptık / Neden:** Parquet + zstd. gzip ile boyut farkı 0,09 MiB (ihmal edilebilir), sorguda zstd en hızlı (0,28 s), yazması snappy'den yavaş değil. snappy boyutta %15 daha büyük ve sorguda daha yavaş. JSON'da şema çıkarımı 2,65 s, elle şema 0,12 s (olcumler.csv "JSON şema çıkarımı / elle şema süresi") → şema elle verildi.
**Pushdown:** `kanit/explain-1.txt`'te `ReadSchema` 7 sütundan 5'ini okur (projection pushdown), `PushedFilters: [IsNotNull(sensor_id)]` (predicate pushdown); ayrıntı Bölüm 7.

## 5.2 Nesne deposu ve dosya düzeni (Z4)

Kıyas: (a) bölümsüz, (b) `tarih=…/` iskelet çıktısı, (c) `tarih=…/` + günlük birleştirme. Tek gün (2026-12-01) sorgusu, 3 tur ortanca (`kanit/a6-duzen.txt`, `olcumler.csv` Z4).

**Tablo 10 — Dosya düzeni**

| Düzen | Dosya | Toplam (MiB) | Ort. dosya (MiB) | Listeleme (s) | Tek gün sorgusu: okunan dosya · MiB · süre (s) |
|---|---|---|---|---|---|
| (a) bölümsüz | 16 | 40,3 | 2,52 | 0,032 | 16 · 40,3 · 0,47 |
| (b) `tarih=…/` iskelet | 112 | 43,1 | 0,38 | 0,061 | 8 · 3,1 · 0,45 |
| **(c) `tarih=…/` + birleştirme (seçilen)** | **14** | 38,5 | 2,75 | 0,021 | **1 · 2,7 · 0,28** |

Birleştirme süresi 8,89 s (`repartition(tarih)`). **Ne yaptık / Neden:** tarih bölümleme, çünkü soruların çoğu zaman aralığına göre. (b) bölümlüdür ama 112 küçük dosya (ort. 0,38 MiB) bırakır; (c) gün başına 1 dosya yapar, tek gün sorgusu 8 yerine 1 dosya okur ve 0,45 s → 0,28 s olur. Bu veri boyunda listeleme süreleri milisaniye düzeyinde; küçük dosyanın asıl bedeli ölçekle (günde dosya sayısı × 1095 gün) büyür. **Hesap** (`analiz/a6_kucuk_dosya.py` → `kanit/a6-kucuk-dosya.txt`; Bölüm 3'ün sayılarıyla: 1095 günde 63,08 TiB Parquet → günde ≈ 59,0 GiB): dosyalar 128 MiB'a birleştirilirse günde ≈ 472, 1095 günde ≈ 517 bin dosya olur. Ham olayları akış işi her 10 s'lik yığında bölüm başına bir dosya olarak yazsaydı (örnek: 12 bölüm) günde 8.640 × 12 = 103.680 dosya olurdu (ortalama ≈ 0,58 MiB, iskeletin 0,38 MiB'lık dosyalarıyla aynı düzey); 1095 günde ≈ 113,5 milyon dosya, yani ≈ 220 kat fazla. S3'te bir listeleme isteği en çok 1.000 anahtar döndürür: tabloyu listelemek ≈ 113.500 istek, tek günlük sorgu 472 yerine 103.680 dosya açar. Bu yüzden düzen (c) seçildi ve sürekli yazılan tablolarda düzenli birleştirme (Delta'da `OPTIMIZE`) gerekir.
**Nesne deposunun bedeli / atomik yeniden adlandırma yokluğu / yarım kalan çıktı:** S3'te klasör yoktur, yalnızca anahtar önekleri vardır. Bu yüzden "klasörü yeniden adlandırarak yayımla" işlemi atomik değildir: dosya dosya kopyalama ve silmedir. Spark'ın çıplak Parquet `overwrite`'ı önce eski dosyaları siler, sonra yeni dosyaları `_temporary/` altına yazıp iş sonunda taşır. Adım 10'da bu yazma yarıda kesildiğinde eski 3.000.000 satır silinmiş, yenisi yayımlanmamış, klasör okunamaz hâle gelmiştir (Tablo 12). Yarım kalan çıktının çaresi tablo biçimidir (5.3).

## 5.3 Tablo biçimi (Z7)

Temiz tablo Delta olarak `s3a://tablolar/iot`'a yazıldı (tarih=…/, gün başına 1 dosya, zstd; 2.992.700 olay; temizle + yaz 14,21 s — olcumler.csv Z5).
**İkinci yazma: hatalı kayıt düzeltmesi.** Toplu iş bölgesi boş 1.187 olayı tabloda boş bırakıp yalnızca T1 sorgusunda dolduruyordu. `MERGE` ile bu olaylar tabloda kalıcı olarak `sensorler.csv`'den düzeltildi (`is/a10_delta.py`, `kanit/a10-delta.txt`). Satırlar 14 günün hepsine dağıldığı için `MERGE` 1.187 satır için 14 dosyanın 14'ünü de yeniden yazdı (11,5 s). Delta dosya içinde güncelleme yapmaz, dosyayı bütünüyle yeniden yazar.

**Tablo 11 — `DESCRIBE HISTORY delta.`s3a://tablolar/iot`` ve zaman yolculuğu**

| Sürüm | İşlem | Ne | Olay | Bölgesi boş |
|---|---|---|---|---|
| 0 | WRITE | iskeletin ilk çıktısı (tekrarlar dahil, 112 dosya) | 2.993.884 | — |
| 1 | WRITE | Adım 8 temiz tablo (14 dosya) | 2.992.700 | 1.187 |
| 2 | MERGE | bölge düzeltmesi (`numTargetRowsUpdated=1187`) | 2.992.700 | **0** |

`versionAsOf=1` ve `timestampAsOf='2026-12-09 19:19:03'` ile eski sürüm okunuyor: 1.187 boş bölge hâlâ orada. Örnek: `sensor-148`'in 2026-12-06 07:22:32 olayı sürüm 1'de `bolge=None`, sürüm 2'de `Ege`. Eski sürümlerin dosyaları silinmez: güncel sürüm 14 dosya okurken klasörde 140 dosya (111,7 MiB) vardır. `VACUUM` saklama süresinden eski dosyaları siler. Bu yüzden zaman yolculuğu penceresi bir depolama maliyetidir, 1095 günlük saklamada ayrıca karar verilmelidir.

**Atomik yazma deneyi** (`is/a10_kes.sh`, `kanit/a10-kes-*.txt`, olcumler.csv adım 10, Z7). Önce 3.000.000 ham olay `surum=1` olarak yazıldı. Sonra aynı veri `surum=2` olarak `overwrite` ile üzerine yazılırken iş kesildi. Kesme iki türlü yapıldı: Ctrl+C (SIGINT, terminaldeki gibi bütün süreç grubuna) ve `kill -9` (elektrik kesilmesi gibi, temizlik şansı yok). Kesme anı Spark UI'dan izlendi: 16 yazma görevinin 2–3'ü bitmişken. Tam yazma bu makinede 13–18 s sürüyor.

**Tablo 12 — Yarıda kesilen yazma: Delta ↔ çıplak Parquet**

| | Delta | Çıplak Parquet |
|---|---|---|
| Ctrl+C sonrası okunan | **3.000.000 satır, hepsi `surum=1`** | **okunamıyor** (`UNABLE_TO_INFER_SCHEMA`) |
| `kill -9` sonrası okunan | **3.000.000 satır, hepsi `surum=1`** | **okunamıyor** |
| Klasörde kalan | kesilen yazmanın 2 (Ctrl+C) / 16 (`kill -9`, 40,3 MiB) dosyası; Delta günlüğünde yok, okuyucu görmez | görünür Parquet 0; `_temporary/` altında 11 / 16 yarım dosya |
| Geçmiş | yalnızca v0; yarım yazma sürüm oluşturmadı | — |

Delta'da bir yazma, `_delta_log/`'a bir JSON dosyasının yazılmasıyla görünür olur. Bu tek nesnenin yazılması atomiktir: ya vardır ya yoktur. Veri dosyaları önce yazılır, günlük kaydı en son. Kesilen yazmanın dosyaları klasörde kalsa da günlükte olmadıkları için okunmaz. `kill -9` deneyinde 16 dosyanın hepsi tamamlanmış (20:37:11–13), sinyal ise commit'ten önce gelmişti (20:37:13,6). Yani "veri yazıldı ama tabloya girmedi" durumu da görüldü. Yetim dosyaları `VACUUM` temizler.

**Tablo biçimi olmasaydı hangi hatayı yaşardık?** Gece çalışan toplu iş, temiz tabloyu `overwrite` ederken kesilirse (bellek hatası, makine kapanması, S3 kesintisi) dünkü tablo da yok olurdu. Servis ve panolar boş ya da okunamaz bir klasör görürdü, 1095 günlük geçmiş yeniden hesaplanmak zorunda kalırdı. Delta'da aynı kesinti, okuyucuya hiç yansımaz: son başarılı sürüm okunmaya devam eder. Ek olarak, yanlış bir düzeltmeyi (`MERGE`) `versionAsOf` / `RESTORE` ile geri alabiliyoruz.

---

# 6. Bölümleme, çoğaltma, tutarlılık (Z3)

**Tablo 13 — Anahtar adayları** (`kanit/a7-bolumleme.txt`, 2.993.884 olay)

| Aday | Anahtar sayısı | En büyük anahtar payı | En büyük/medyan | Sıcak nokta? |
|---|---|---|---|---|
| `sensor_id` | 201 (200 + boş) | %0,52 (`sensor-066`) | 1,02 | yok |
| `bolge` | 8 (7 + boş) | %14,48 (Akdeniz) | 1,02 | yok; ama anahtar sayısı çok az |
| zaman | — | en yoğun saat/ortalama 1,03 | — | yok |

**Tablo 14 — En yüklü bölüm ÷ ortalama** (`kanit/a7-bolumleme.txt`, `olcumler.csv` Z3)

| Anahtar → bölüm işlevi | 3 bölüm | 6 bölüm | 12 bölüm |
|---|---|---|---|
| `sensor_id`, Spark hash (murmur3) | 1,11 | 1,16 | 1,38 |
| **`sensor_id`, Kafka crc32 (bizim üreticinin gerçekte kullandığı)** | **1,09** | **1,22** | **1,35** |
| `sensor_id`, Kafka murmur2 (Java istemcisi) | 1,05 | 1,36 | 1,44 |
| `bolge`, Spark hash | 1,30 | 2,60 (5/6 dolu) | 3,47 (7/12 dolu) |

**Ne yaptık / Neden:** anahtar `sensor_id`. Hacim dengeli (en büyük/medyan 1,02); aynı sensörün olayları aynı bölümde ve sıralı kalır (sensör başına son görülme ve tekrar ayıklama için gerekir). `bolge` reddedildi: yalnızca 7 değer; 6 bölümde 5'i, 12 bölümde 7'si dolu, en yüklü/ortalama 2,60 ve 3,47. Dengesizlik `sensor_id`'de de bölüm sayısıyla artıyor (1,09 → 1,35, crc32); sebep sıcak anahtar değil, 200 anahtarın azlığı (karma çarpışmaları). **Sıcak nokta çözümü (tuzlama vb.) uygulanmadı:** en büyük anahtar %0,52, gerek yok; önce/sonra ölçümü bu yüzden yok. Çarpıklık hacimde değil **anomalide** (Bölüm 10).
**Bölüm sayısı.** Bir bölümün kaldırdığı yazma hızı ölçüldü (`is/a11_kafka_perf.py`, `kanit/a11-kafka-perf.txt`, `olcumler.csv` adım 11 Z3): `kafka-producer-perf-test`, 2.000.000 × 143 bayt, `acks=all`, 1 ısınma + 3 tur, sıra dönüşümlü, ortanca.

**Tablo 15 — Kafka yazma hızı, ana makine (tek aracı, tek disk)**

| Konu | MB/s | kayıt/s | p99 gecikme (ms) |
|---|---|---|---|
| 1 bölüm (`perf-1`) | 91,40 | 670.241 | 305 |
| 12 bölüm (`perf-12`) | 134,89 | 989.120 | 5 |

Kartın tepesi 480.000 olay/s × 142,5 bayt = 68,4 MB/s. Formül (`analiz/adim11-komutlar.md` §1): bölüm ≥ 68,4 ÷ (91,40 × 0,7) = 1,07 → **en az 2**. Anahtar dengesizliğiyle büyütülünce (en yüklü ÷ ortalama, Tablo 14) 3 bölümde gereken 1,17, 6'da 1,30, 12'de 1,44 bölümlük hız; üçü de yeter. 12 bölüm hızı 12 kat değil yalnızca 1,48 kat artırdı: bu makinede darboğaz bölüm değil tek disk ve tek aracı. Tek bölümde p99 gecikme 305 ms, 12 bölümde 5 ms: tek bölüm doyuyor, iş parçacıkları tek kuyrukta bekliyor. **Sınır:** tek makine ölçümü; üç aracılı, RF=3'lü kümede `acks=all` her yazımda kopyaları da bekler, bölüm başına hız düşer. Bu yüzden formülün en az 2 değeri alt sınırdır. **Öneri (Reyhan):** N = 6. Tepe yükte 2 bölümün üstünde pay bırakır, dengesizlik 1,22 ile 3'e yakın kalır (12'de 1,35), tüketici tarafında 6 Spark görevine kadar paralellik verir. **[BEKLİYOR: N kararı ve konunun N bölümle yeniden açılması — Ozan — `adim11-komutlar.md` §1 sonu]**

**Tekrar (idempotentlik).** Toplu: 6.116 satır bütün alanları aynı tekrar, `dropDuplicates` ile atıldı (3.000.000 → 2.993.884; olcumler.csv adım 8; üreticinin bildirdiği sayıyla aynı). Atılmasaydı sayımlar şişerdi (T1 `olay` sütunu). Akış: üretici 7.417 olay gönderdi, Kafka'da 7.435 mesaj, fark +18 (%0,24): üretici tekrarları "gönderilen"e saymıyor (`kanit/akis-a-ilk-deneme.txt`). Tekrar tanımı `sensor_id + olay_zamani` değil, **bütün alanlar** (IoT olayında kimlik alanı yok; ekip kararı, `EKIP_NOTLARI.md`). Kararın dayanağı (`is/a6_kirli.py`; resmi çıktı ana makinede `kanit/a6-kirli.txt`, Furkan'ın makinesindeki kopya `kanit/a6-kirli-furkan.txt` ile sayılar birebir aynı): (a) ham 3.000.000 satırda bütün alanları aynı fazla kopya 6.116 (%0,204), üreticinin bildirdiğiyle birebir; (b) `sensor_id + olay_zamani` aynı ama değerler farklı **15 anahtar / 30 satır**. Yani anahtar-bazlı ayıklama bu 15 çiftte gerçek (farklı değerli) ölçümlerden birini atardı; bütün alanlara göre `dropDuplicates` atmaz.

**Çoğaltma düzeni:** kitte Kafka RF=1, S3 1 kopya; üretimde Kafka RF=3 + `min.insync.replicas=2`, nesne deposu çoğaltmalı.
**Bölünmede C mi A mı, PACELC sınıfı:** veri yolu (üretici → Kafka → B katmanı → Delta) **PC/EC**. Bölünmede tutarlılığı seçiyoruz: `acks=all` + idempotent üretici, kopyalar onaylamadan yazıyı kabul etmez (üretimde `min.insync.replicas=2`; yeterli kopya yoksa yazı reddedilir, Kafka o bölüm için kullanılamaz olur); akış işi de Kafka'ya ulaşamadığında yığını bekler ya da düşer, eksik veriyle sonuç yazmaz. Kafka durdurma deneyi bunu gösterdi (Tablo 23 satır 1): 60 s'lik kesintide sistem yazı/okuma açısından **kullanılamaz** oldu, ama olay kaybolmadı ve sayım tutarlı kaldı (üretici bellekte tuttu, iş checkpoint'ten devam etti; 41.401 olayda eksik 0, fazla 0). Bölünme yokken de gecikme yerine tutarlılık: `acks=all` her yazıda kopyaları bekler (Tablo 13'teki hız tek makine üst sınırıdır), B katmanı 12 dk watermark'la geç veriyi bekler. Bilinçli istisna A katmanı (uyarı): orada **EL** seçildi, 30 s'den geç olay sayıma girmez (Tablo 17), karşılığında uyarı 30 s'de çıkar. Kartın "hiçbir olay kaybolmamalı" koşulu C'yi, "30 s içinde uyarı" koşulu A katmanındaki L'yi zorunlu kılıyor; iki katman bu yüzden var.

---

# 7. Toplu hat (Z5)

**İş (`is/toplu_is.py`):** ham JSON (3.000.000) → temizleme → `sensorler.csv` ile join (200 satır) → toplulaştırma (T1, T2) → Delta. Temiz olay: 2.992.700. Temizle + Delta'ya yaz 14,21 s; T1 ilk sorgu 1,57 s; T2 ilk sorgu 2,81 s (`olcumler.csv` Z5).

**Shuffle yapısı ve `explain` yorumu** (tam yorum `kanit/explain-yorum.md`; planlar `kanit/explain-1.txt`, `explain-2.txt`; `shuffle.partitions=8`, AQE açık):
- **T1 (bölge × saat):** Scan, `ReadSchema` ile 7 sütundan 5'ini okur (`nem`, `tarih` okunmaz). `sensorler.csv` 6,3 KiB, eşik 10 MB'ın çok altında → Spark kendisi **BroadcastExchange** seçti. Shuffle `groupBy(bolge, saat)` yüzünden kaçınılmaz (aynı bölge-saatin satırları farklı görevlerde); ön toplama sayesinde ağdan ara sayılar geçer.
- **T2 (sensör anomali):** tablo iki kez okunur (sensör istatistiği, olayları işaretleme); 3 shuffle: (1) istatistik için `groupBy(sensor_id)`, (2) ilk planda **SortMergeJoin** için iki tarafın `sensor_id`'ye göre karıştırılması (pahalı olan; Spark istatistik tablosunun küçüklüğünü bilmiyor), (3) `orderBy` için range partition (200 satır, önemsiz). AQE sonradan BroadcastHashJoin'e çevirdi, ama büyük taraf shuffle'ı o sırada zaten yapılmıştı.
- **Aşağı itilen filtre:** `PushedFilters: [IsNotNull(sensor_id)]` (boş anahtar zaten eşleşemez).

**Spark UI** (`kanit/spark-ui-asamalar.png`, `spark-ui-asama3-gorev-dagilimi.png`, `spark-ui-t1-sql.png`): 50 tamamlanmış, 40 atlanmış aşama; 3. aşama 16 görev, giriş 411,5 MiB, shuffle yazma 94,7 MiB, görev süreleri 1–4 s, **çarpıklık yok**. T1 SQL planı (`spark-ui-t1-sql.png`): Parquet taraması 14 dosya, 30,2 MiB, 2.992.700 satır.

![Spark UI, Jobs/Stages: tamamlanan ve atlanan aşamalar](../kanit/spark-ui-asamalar.png)

**Şekil 2 — Spark UI, aşamalar.** Toplu iş ve T1/T2 sorgularının aşamaları: 50 tamamlanmış, 40 atlanmış (önceki işin shuffle çıktısı yeniden kullanıldığı için atlanan aşamalar yeniden hesaplanmaz). Shuffle okuma/yazma sütunları Exchange düğümlerinin karşılığıdır.

![Spark UI, 3. aşamanın görev süresi dağılımı](../kanit/spark-ui-asama3-gorev-dagilimi.png)

**Şekil 3 — Spark UI, 3. aşamanın görev süresi dağılımı** (`dropDuplicates` için ham JSON okuma → shuffle'a yazma; 16 görev, giriş 411,5 MiB / 3.000.000 kayıt, shuffle yazma 94,7 MiB). Görev süresinin ortancası da en büyüğü de 4 s; giriş görev başına 29,2 MiB ile eşit (en kısa görev 1 s, yalnızca 1,2 MiB'lık son parçayı okuyor) → **çarpıklık yok**, çarpıklık çözümü (tuzlama vb.) gerekmedi.

**Performans kararı: `broadcast(istat)` (T2).** Aynı veriyle 3 tur + ısınma, ortanca (`kanit/a8-performans.txt`, `olcumler.csv` Z5):

**Tablo 16 — T2 `broadcast` önce/sonra**

| | Önce (SortMergeJoin) | Sonra (`broadcast(istat)`) |
|---|---|---|
| Shuffle'a yazılan veri | 39,41 MiB | 0,24 MiB |
| Süre (ortanca) | 1,35 s | 0,92 s (%32 kısalma) |

Üç ayrı koşuda süre kazancı %9–32 oynadı (1,27→1,00; 1,27→1,16; 1,35→0,92 s): bu veri boyunda süre oynak, **tutarlı kanıt shuffle verisindeki düşüş**. Sonuçlar iki sürümde birebir aynı. **Neden:** broadcast edilen istatistik tablosu sensör sayısıyla (200) sabit, shuffle edilen veri olay sayısıyla doğrusal büyür → gerçek ölçekte kazancın büyümesi beklenir (ölçülmedi). **Alternatif:** `spark.sql.shuffle.partitions` (kitte zaten 200 → 8) shuffle'ı küçültür ama kaldırmaz; reddedildi.

Kirli veri kararları Bölüm 10.3'te, grafikler Bölüm 10.4'te.

---

# 8. Akış hattı (Z8)

**Konu tasarımı:** konu `sensorler`, anahtar `sensor_id`. Bölüm sayısının hesabı Bölüm 6'da (Tablo 15; formülle en az 2, öneri 6). **Seçilen N = 6** (Ozan; Reyhan'ın önerisi): tepe yükte formülün en az 2 değerinin üstünde pay bırakır, en yüklü bölüm oranı 1,22 ile 3 bölüme yakın kalır (12'de 1,35), tek düğümde 12 bölüm hızı yalnızca 1,48 kat artırdığı için daha fazlası kazandırmıyor (Tablo 14, 15). Sıralama garantisi yalnızca bölüm içinde (aynı sensör sıralı); bölümler arası ve konu genelinde yok.
**Üretici ayarları:** kit varsayılanı `acks=all` + idempotent. `acks=all`, bütün eşzamanlı kopyalar yazımı onaylayana kadar bekler; idempotent üretici, Kafka içindeki yeniden denemelerde aynı mesajı iki kez yazmaz. Kart "hiçbir olay kaybolmamalı" dediği için doğru seçim; bedeli gecikme. Kitte RF=1 olduğundan `acks=all` fiilen yalnızca lideri bekler, fark RF=3'te ortaya çıkar; `--acks 1` farkı ölçülmedi. Üreticinin bilerek iki kez gönderdiği olaylar (%0,2) uygulama düzeyinde tekrardır, idempotent üretici bunları ayıklamaz; B katmanı ayıklar.

**İki katmanlı tasarım (watermark çelişkisinin çözümü).** Kartın 30 s uyarısı ↔ sıfır kayıp + %15 olay 10 dk geç. Tek watermark ikisini birden sağlayamaz: `append` modunda pencere sonucu watermark kadar gecikir (10 dk'lık watermark'la uyarı 30 s'de çıkamaz). Çözüm (`is/akis_hatti.py`):
- **A katmanı (uyarı):** pencere 1 dk, watermark 30 s, `update` modu (pencere kapanmadan sonuç), tetik 10 s. **Ödün:** 30 s'den geç gelen olay A'nın sayımına girmez, yani kayıp sınırından burada ödün veriyoruz. İlk gözlem: 19:07–19:08 penceresi pencere kapanmadan 19:07:20'de yazıldı (`kanit/akis-a-ilk-deneme.txt`, saatler UTC); 13 yığın, hata yok. Bu ölçüm değil, gözlem; uyarı gecikmesi deneyde ölçülecek.
- **B katmanı (doğruluk):** watermark 12 dk (10 dk geç + pay), tekrar ayıklama, `append` → Delta; geç veri sayıma girer, sonuç ~12 dk gecikir. **Ödün:** 30 s uyarı için kullanılamaz; kayıp sınırı bununla karşılanır.
- Watermark değerleri başlangıç değeri, deneyle doğrulanacak. Pencere 1 dk sabit (tumbling): eşikler 1 dk pencerenin en büyük değerine göre seçildi (A1, `kanit/a1-esik.txt`); kayan pencere aynı olayı birden çok pencerede tutup durumu katlar, oturum penceresi sensör sürekli ölçtüğü için anlamsız. Karttaki "son 10 dk" sorusu, okuma anında son 10 pencerenin birleştirilmesiyle yanıtlanır; kodda 10 dk'lık ayrı bir pencere yoktur, tetik 10 s.

**Geç veri gözlemi:** ilk yığında `sensor-074`'ün `son_gorulme`'si 19:03:04, ötekiler ≈19:06 → ~3 dk geride (`kanit/akis-a-ilk-deneme.txt`).

**Tablo 17 — Watermark deneyi** (kart %15 ↔ `--gec-orani 0.3`, her biri 25 dk; `analiz/adim11-komutlar.md` §2; ölçüldü: `kanit/a11-kart-15.txt`, `kanit/a11-gec-30.txt`; ana makine, konu 6 bölüm; %50 koşusu için Tablo 23 satır 3)

| Koşu | Gönderilen | Kafka'daki mesaj | wm12 sayıma girmeyen (%) | wm30 sayıma girmeyen (%) |
|---|---|---|---|---|
| kart-15 | 147.892 | 148.189 (+297 tekrar, 66 kirli) | 0 / 79.643 (%0,00) | 19.720 / 141.224 (%13,96); yalnız koşu içindeki pencerelerde 15.171 / 132.393 (%11,46) |
| gec-30 | 147.951 | 148.257 (+306 tekrar, 64 kirli) | 0 / 82.080 (%0,00) | 39.605 / 144.932 (%27,33); yalnız koşu içindeki pencerelerde 31.134 / 133.534 (%23,32) |

**Ne gördük:** 12 dk'lık watermark iki koşuda da hiçbir olayı kaçırmadı; 30 s'lik watermark'ın kaçırdığı pay geç veri oranıyla birlikte büyüdü (koşu içi pencerelerde %11,46 → %23,32; %50'de %46,11, Tablo 23 satır 3). Kaçan pay geç oranın biraz altında, çünkü geç olayların bir kısmı 30 s'den az gecikiyor ya da penceresi henüz kapanmamışken geliyor. Bedel gecikmede: yazım gecikmesi ortancası wm12'de 780 s, wm30'da 90 s (iki koşuda da aynı; `kanit/a11-*.txt`). "Koşu içi" satırı, üretici başlamadan önceki dakikalara düşen pencereleri dışarıda bırakır (`a11_olc.py --kosu-basi`); onlar yalnız geç olaylardan oluştuğu için payı ~2,5–4 puan şişiriyordu.

Gönderilen ↔ Kafka farkı: tekrar + kirli kayıt (2 dk betik sınamasında +18 tekrar, 7 kirli: `kanit/a11-deneme-2dk.txt`; **bu sınama rapor sonucu değildir**, satırları olcumler.csv'de yok). wm12 tablosunda ilk pencere ~13. dakikada kapanır; 25 dk'lık koşuda verinin son ≈12 dk'sı karşılaştırılmaz (`EKIP_NOTLARI.md`).
**Yeniden başlatma deneyi ve teslim garantisi.** **Ne yaptık:** B katmanı (`--watermark-b "3 minutes"`, pencereler kısa sürede kapansın diye; teslim garantisi watermark'tan bağımsız) çalışırken üretici 12 dk (`--gec-en-fazla-dk 2`) olay gönderdi; 5. dakikada iş `pkill -9 -f SparkSubmit` ile çöküş gibi öldürüldü, 1,5 dk sonra aynı komutla yeniden başlatıldı (`adim11-komutlar.md` §4). **Ne gördük:** gönderilen 71.116, Kafka'da 71.238 (+122 tekrar, 30 kirli); kapanmış 12 pencerede olması gereken 54.312 olayın **54.312'si sayıldı: eksik 0, fazla 0, aynı pencere iki kez yazılmış 0** (`kanit/a11-yeniden-baslatma.txt`). Delta geçmişi 0–25 kesintisiz, her sürüm bir kez (`kanit/a11-yeniden-baslatma-tarihce.txt`); yeniden başlayan ilk yığın checkpoint'teki ofsetten devam edip öldürme sırasında Kafka'da biriken 10.062 olayı işledi. **Teslim garantisi:** B katmanında **tam bir kez (etkin olarak)**: checkpoint hangi ofsete kadar işlendiğini, Delta her yığını tek commit olarak yazar, tekrar ayıklama da üreticinin çift gönderdiği olayları atar; deney üçünün birlikte kayıp ve çift sayım üretmediğini gösterdi. Üreticiden Kafka'ya `acks=all` + idempotent üretici (rapor 8). **Sınırlar:** çöküş iki yığının arasına düştü (yığın 10 commit edildikten 16 s sonra); yazma ortasında çöküş akışta denenmedi (Delta'nın yarıda kesilen yazması toplu tarafta Tablo 12'de denendi); tek koşu. A katmanının checkpoint'i yok (Spark geçici `/tmp`); yeniden başlatma deneyi B katmanında yapılır.

---

# 9. Servis deposu ve arama / pano (Z6, Z9)

## 9.1 Servis deposu (Z6)

**Seçim: MongoDB 7.0** (kit, `--profile servis`). Toplu sonuçlar Spark ile Delta tablosundan hazırlanıp (`is/servis_hazirla.py`, 14,96 s) `araclar` kapsayıcısından MongoDB'ye yüklendi ve her erişim deseni ölçüldü (`is/servis_yukle.py`, `kanit/servis-mongo.txt`, `olcumler.csv` adım 9 Z6). İstemci Docker ağının içinde, uygulama sunucusunun duracağı yerde; süre sürücü + ağ + MongoDB gidiş-dönüşüdür. Her desen 200 ısınma + 3 tur × 2.000 çağrı, her çağrıda rastgele sensör/saat/bölge; p99 üç turun p99'larının ortancası. Sınır senaryo kartında: **p99 ≤ 50 ms**.

**Tablo 18 — Erişim desenleri ve ölçülen gecikme**

| Kod | Sorgu (kim okur) | Kaynak soru | Sıklık (varsayım) | Koleksiyon, dizin | p50 (ms) | p99 (ms) |
|---|---|---|---|---|---|---|
| S1 | Sensör kartı: boyut + anomali oranı + son görülme (operatör ekranı) | T2, A2 | her açılışta; pano 10 s'de bir yeniler | `sensorler`, `_id` | 0,22 | 0,36 |
| S2 | Bir sensörün son 24 saati, saatlik (grafik) | T1/T2 ayrıntı | kart açılınca | `sensor_saat`, `{sensor_id, saat}` | 0,37 | 0,53 |
| S3 | Bölgenin günlük deseni, 24 saat | T1 | günde birkaç kez | `bolge_saat`, `{bolge, saat}` | 0,29 | 0,46 |
| S4 | En çok anomali veren 10 sensör | T2 | pano yenilemesinde | `sensorler`, `{anomali.oran: -1}` | 0,26 | 0,41 |
| S5 | Susan sensörler (son görülme 15 dk'dan eski) | A2 | pano yenilemesinde | `sensorler`, `{son.zaman}` | 0,23 | 0,37 |

Bütün desenler sınırın çok altında: en kötü p99 0,65 ms (S2'nin kova biçimi, Tablo 19). Sıklık sütunu senaryo kartında olmadığı için varsayımdır; gecikme ölçülmüştür. S5 bu veride 0 sensör döndürdü (veri sonundan önceki 15 dk'da susan sensör yok).

**Neden MongoDB:** sorguların hepsi anahtarla (sensör, bölge) ya da küçük bir dizinli sıralamayla cevaplanıyor; ilişkisel join ya da serbest metin araması yok. Belge modeli sensör kartını tek okumada verir (S1), şema esnek (akıştan gelen alanlar eklenebilir) ve kitte hazır. **Alternatifler:** Redis daha hızlı olurdu ama S2/S4/S5 gibi aralık ve sıralama sorguları için yapıları elle kurmak gerekir ve veri bellekte tutulur; PostgreSQL bu desenleri de karşılar ama join'e ihtiyacımız yok ve kitte yok; Elasticsearch arama içindir, bizde metin araması yok (Z9 pano kararında yeniden değerlendirilir); Cassandra çok yüksek yazma hızında güçlüdür ama tek sorgu deseni için tablo tasarımı ister ve kitte yok.

**Veri modeli (gömme ↔ referans):**
- `sensorler`: sensör başına 1 belge, `_id = sensor_id`. Boyut bilgisi, anomali özeti (`anomali: {olay, sayi, oran}`) ve son ölçüm (`son: {zaman, sicaklik, titresim}`) **gömülü**: hep birlikte okunuyor, belge küçük ve büyümüyor (ort. 190 bayt).
- `sensor_saat`: sensör × saat başına 1 belge, sensöre `sensor_id` ile **referans**. `_id` doğal anahtar: `sensor-148|2026-12-06T07`. Aynı saat yeniden yazılırsa üzerine yazılır, yani yükleme yeniden çalıştırılabilir (idempotent).
- `bolge_saat`: T1'in 168 satırı, `_id = bolge|saat`.

**Tablo 19 — "Sensörün son 24 saati" (S2) için iki model ve dizin**

| Model | Belge | Ort. belge (bayt) | Veri (MiB) | p99 (ms) | İncelenen belge (24 dönen için) |
|---|---|---|---|---|---|
| **(A) saat başına belge, `{sensor_id, saat}` dizini (seçilen)** | 67.200 | 184 | 11,79 | 0,53 | 24 (IXSCAN) |
| (B) sensör-gün kovası: 24 saat bir belgede gömülü | 2.800 | 3.151 | 8,41 | 0,65 | — |
| (A), dizinsiz (tam tarama) | 67.200 | 184 | 11,79 | 22,77 | 67.200 (COLLSCAN) |

**Ne yaptık / Neden:** (A) ve (B) gecikmede aynı düzeyde. (B) %29 daha az yer tutuyor ve dizinde 24 kat daha az anahtar var. Yine de (A) seçildi, çünkü aynı sonuç yeniden yazılabilir (iş yeniden başlatılınca ya da ağ hatasından sonra yazım tekrarlanınca; tekrar bu hatta gerçek: Kafka'da 7.417 gönderilen olaya karşı 7.435 mesaj ölçüldü, Bölüm 10): (A)'da tekrar eden yazım aynı `_id`'nin üzerine yazar, (B)'de saat bir diziye `$push` ile eklenir ve aynı saat diziye iki kez girer, ayrıca belge gün boyunca büyür. **Dizin şart:** dizinsiz aynı sorgu 24 belge için 67.200 belgeyi tarıyor (p99 22,77 ms; bu 14 günlük, 200 sensörlük veride hâlâ sınırın içinde). Tarama süresi belge sayısıyla doğrusal büyür: 1095 günde belge sayısı 1095 ÷ 14 ≈ 78 kat olur, aynı tarama yaklaşık 78 × 22,77 ≈ 1,8 s sürerdi (hesap, ölçülmedi). Dizinli sorgu ise yalnızca dönen 24 belgeyi okur.

**Shard anahtarı ve monoton anahtar riski** (kitte tek düğüm, sharding yok; 4 shard varsayımıyla hesap, `kanit/servis-mongo.txt`): `sensor_saat` büyüyen koleksiyondur. `{saat: 1}` anahtarı monoton artar: aralık bölümlemede yeni saat hep en büyük aralığa düşer, son saatin 200 yazımının **%100'ü** tek shard'a gider, diğer üçü boşta kalır (sıcak shard). `{sensor_id: "hashed"}` ile aynı 200 yazım shard başına 48 / 52 / 41 / 59 dağılır (en yüklü ÷ ortalama 1,18). Seçimimiz **`{sensor_id: "hashed"}`** olurdu. S2 her zaman `sensor_id` içerdiği için tek shard'a gider. Bedeli: S4/S5 gibi bütün sensörleri tarayan sorgular bütün shard'lara sorulur, ama onlar 200 belgelik `sensorler` koleksiyonunda; bu koleksiyon küçüktür ve sharding gerekmez. Bölümleme sorusu Kafka'daki anahtar seçimiyle aynıdır: Kafka'da da anahtar `sensor_id` (Bölüm 6).

**Sınırlar:** (1) Servis deposu şimdi toplu sonuçlarla dolu. Akış hattının (A katmanı) son ölçümü ve uyarıları `sensorler.son` alanına `_id` ile `upsert` etmesi tasarımdır, kodlanmadı. (2) Ölçüm tek istemci, tek iş parçacığı, eşzamanlı yük yok; gerçek pano yükünde p99 artar. (3) Veri belleğe sığıyor (toplam ≈ 20 MiB), disk okuması ölçülmedi.

## 9.2 Pano (Z9)

**Seçim: Python ile üretilen HTML pano** (`is/pano.py` → `analiz/pano.html`, ekran görüntüsü `kanit/pano-1.png`). Şablon 3 için yönerge Kibana, Grafana ya da Python/R ile güncellenen grafiklerden birini istiyor.

![Sensör izleme panosu](../kanit/pano-1.png)

**Şekil 4 — Sensör izleme panosu** (`analiz/pano.html`, 10.12.2026 02.00'de üretildi). Üstte dört gösterge: sensör sayısı, genel anomali oranı (%0,40), susan sensör sayısı (0) ve en yüksek anomali oranı (`sensor-069`, %2,51). Altta en çok anomali veren 10 sensör (T2), bölge × Türkiye saati ortalama sıcaklık ısı haritası (T1) ve en yüksek oranlı sensörün son 24 saati; kırmızı nokta o saatte en az bir anomali olduğunu gösterir.

- **Ne gösteriyor:** iki toplu sorunun (T1, T2) cevabı ve A2'nin ("hangi sensör sustu?") servis tarafı. Grafiklerin üzerine gelince değerler görünür; çubuk grafiğin altında bir tablo görünümü var.
- **Verisini nereden alıyor:** doğrudan servis deposundan (MongoDB, Bölüm 9.1). Her üretimde 9.1'deki S2–S5 sorgularıyla okunur; pano için ayrı bir veri kopyası yok.
- **Ne sıklıkla güncelleniyor:** betik `--aralik 10 --tur 0` ile 10 s'de bir yeniden üretir, sayfa da kendini 10 s'de bir yeniler. Seçilen aralık, akış işinin tetik aralığıyla aynı (Bölüm 8). Bir üretim (MongoDB sorguları + HTML) 3 üretimin ortancasıyla 11,82 ms sürüyor (`olcumler.csv` adım 12 Z9), yani aralığın binde birinden az. Dosya önce geçici adla yazılıp tek adımda değiştirilir; tarayıcı yarım sayfa görmez. Bugün MongoDB'deki veri yalnızca toplu yüklemeyle değiştiği için pano yeni toplu yüklemeden sonra değişir. Akış katmanı `sensorler.son`'a yazınca (9.1, Sınırlar 1) "susan sensör" göstergesi 10 s gecikmeyle canlı olur.

**Alternatifler:** Kibana yalnızca Elasticsearch'teki veriyi gösterir; sonuçları MongoDB'ye ek olarak Elasticsearch'e de yazmak ikinci bir kopya ve ikinci bir senkron sorunu demek, yönergeye göre Docker'a da daha çok bellek ister (en az 5 GB yerine 7 GB; yönerge [1] Bölüm 12). Arama sorgumuz olmadığı için reddedildi. Grafana kitte yok: ayrı bir kapsayıcı ve MongoDB veri kaynağı kurulumu gerekirdi. Python panosu ek kapsayıcı gerektirmiyor; zaten var olan `araclar` kapsayıcısında çalışıyor.

**Sınırlar:** (1) Pano statik HTML'dir; kullanıcı filtresi yok, seçili sensör en yüksek anomali oranlı sensördür. (2) Kimlik doğrulama yok, dosya yerelde açılıyor; gerçek sistemde bir web sunucusunun arkasında olurdu. (3) Ekran görüntüsü tek bir üretimin anıdır.
---

# 10. Veri kalitesi ve bulgular (Z10)

## 10.1 KVKK notu
Veri sözlüğündeki (Ek B) alanların hiçbiri gerçek kişiyi doğrudan tanımlamaz: `sensor_id` bir cihaz kimliği (`sensor-001`…`sensor-200`), `bolge` yedi coğrafi bölgeden biri (il/ilçe/adres değil), ölçümler fiziksel büyüklük. IP adresi, ad, e-posta, koordinat, kullanıcı kimliği yok; dolayısıyla **bu veri kümesinde kişisel veri bulunmuyor**.
Koşullu risk: bir sensör bir kişiye ya da konuta (ör. akıllı ev) bağlanırsa `sensor_id` + zaman damgası + ölçümler yaşam örüntüsü çıkarır ve kişisel veri sayılabilir. O durumda: (1) `sensor_id` anahtarlı karma (HMAC) ile takma adlandırılır, eşleme tablosu ayrı ve erişim kontrollü tutulur; (2) `bolge` il/ilçeye indirgenmez, bölge düzeyinde bırakılır; (3) 1095 günlük ham saklamanın amaca uygunluğu gözden geçirilir (veri minimizasyonu).
**Ne yaptık:** maskeleme uygulamadık, çünkü kişisel alan yok; `sensorler.csv` yalnızca bölge/model/kurulum yılı içerir. Hüküm gerçek Kafka mesajlarıyla doğrulandı: `sensorler` konusundan `kafka-console-consumer` ile alınan 20 mesajın (`kanit/adim3-ornek-olaylar.txt`, anahtar = `sensor_id`) hiçbirinde ad, e-posta, IP, koordinat ya da kullanıcı kimliği yok; yalnızca `olay_zamani`, `sensor_id`, `bolge`, `sicaklik`, `nem`, `titresim` alanları var. Örnek mesaj: `sensor-108	{"olay_zamani": "2026-12-09T20:46:29.596Z", "sensor_id": "sensor-108", "bolge": "İç Anadolu", "sicaklik": 18.22, "nem": 56.2, "titresim": 0.173}`.

## 10.2 Üreticinin dört kusuru ve verideki kanıtı (Adım 3)

**Tablo 20 — Üreticinin dört kusuru ve verideki kanıt**

| Kusur | Veride kanıt | Kaynak |
|---|---|---|
| **Geç olay** (yalnız akış) | İlk yığında `sensor-074`'ün son görülme anı 19:03:04, ötekiler ≈19:06 → ~3 dk geç. Ayrıca konudan okunan 20 mesajda `sensor-108` olayı `olay_zamani` 20:46:29, öteki mesajlar 20:55:02 → 8 dk 33 s (≈8,6 dk) geç; 20 mesajın 6'sı 20:55:02 damgasının 3,7-8,6 dk gerisinde | `kanit/akis-a-ilk-deneme.txt`, `kanit/adim3-ornek-olaylar.txt` |
| **Tekrar** | Toplu: 6.116 satır bütün alanları aynı (3.000.000'un %0,204'ü; ana makinedeki sayım `a6-kirli.txt` üreticinin 6.116'sıyla aynı, Furkan makinesi kopyası `a6-kirli-furkan.txt` de aynı); ayrıca `sensor_id + olay_zamani` aynı, değer farklı 15 anahtar / 30 satır. Akış: 7.417 gönderilen ↔ 7.435 Kafka'da (+18, %0,24) | `olcumler.csv` adım 8 ve Z10; `a6-kirli.txt`, `a6-kirli-furkan.txt`; `akis-a-ilk-deneme.txt` |
| **Kirli kayıt** | Ham veride (tekrarlar atılmadan): `sensor_id` 1.188 (600 anahtar eksik + 588 null), `bolge` 1.191 (589 + 602), `sicaklik` 1.157 (582 + 575), `nem` 1.243 (607 + 636), `titresim` 1.170 (591 + 579); zaman 0; en az 1 kusurlu satır 5.949 (%0,198). Toplu işin tekilleştirmeden sonra saydığı: 1.184 / 1.187 / 1.155 / 1.238 / 1.167. | `kanit/a6-kirli.txt`; `olcumler.csv` adım 6 Z10 ve adım 8 |
| **Çarpık anahtar** | `sensor_id` hacmi **çarpık değil**: en büyük/medyan 1,02, en büyük anahtar %0,52. Çarpıklık **anomalide**: `sensor-060…069` %2,40 (tek tek %2,33–2,51); TX-200'ün kalan 14 sensörü %0,29, yani fazla modelin tamamından değil bu 10 sensörden geliyor (model ortalaması TX-200 %1,17 ↔ diğerleri %0,29–0,30) | `a7-bolumleme.txt`; `olcumler.csv` T2; `analiz/grafik_bulgulari.md`; `analiz/sonuc_t2_sensor_anomali.csv` |

Kit "birkaç anahtar olayların çoğunu üretir" diyor; bizim IoT verimizde sensör hacmi çarpık değil (en çok/medyan 1,02), çarpıklık anomali payında (ilk 10 sensör %29,4). Hacimde görülen tek sapma sessiz/kayıplı 10 sensör (aşağıda).
**Ham veride kusur başına kesin sayım** (tekrarlar atılmadan, 3.000.000 satır, 14 gün; `is/a6_kirli.py` ana makinede `--driver-memory 2g` ile, çıktı `kanit/a6-kirli.txt`, 40 satır `olcumler.csv` adım 6 Z10; Furkan'ın makinesindeki kopya `kanit/a6-kirli-furkan.txt`, sayılar birebir aynı). Boş değer iki biçimde gelir: JSON'da anahtar hiç yok ("eksik") ya da anahtar var, değer `null`:

**Tablo 21 — Ham veride alan başına kusur** (`kanit/a6-kirli.txt`)

| Alan | Anahtar eksik | Değer null | Toplam | Eksik payı |
|---|---|---|---|---|
| `olay_zamani` | 0 | 0 | 0 | - |
| `sensor_id` | 600 | 588 | 1.188 | %50,5 |
| `bolge` | 589 | 602 | 1.191 | %49,5 |
| `sicaklik` | 582 | 575 | 1.157 | %50,3 |
| `nem` | 607 | 636 | 1.243 | %48,8 |
| `titresim` | 591 | 579 | 1.170 | %50,5 |

En az bir alanı kusurlu satır **5.949** (%0,198); geçersiz zaman damgası 0, ayrıştırılamayan JSON satırı 0. İki biçim yaklaşık yarı yarıya (%48,8-50,5), yani üretici "boş"u rastgele iki yolla üretiyor; Spark şemayla okurken ikisini de `null` görür, bu yüzden hat için pratikte fark yok (ayrı bir deneyle doğrulanmadı); ayrımı yine de kayda geçiriyoruz. Bu sayılar toplu işin sayılarından biraz büyük (ör. `sensor_id` 1.188 ↔ 1.184, `bolge` 1.191 ↔ 1.187) çünkü o sayılar tekrarlar atıldıktan sonra alındı; fark kusurlu satırlardan bazılarının aynı zamanda tekrar olmasıdır (`olcumler.csv` adım 8 ile karşılaştırma). Tekrar sayımı iki tanımla yapıldı:
- (a) bütün alanları aynı: 3.000.000 − 2.993.884 tekil = **6.116** fazla kopya (%0,204); üreticinin raporladığı 6.116 ile birebir (null = null eşit sayıldı).
- (b) `sensor_id + olay_zamani` aynı ama değerler farklı: **15 anahtar / 30 satır**; anahtar-bazlı tekilleştirme bu çiftlerde gerçek ölçüm atardı, bu yüzden bütün alanlara göre `dropDuplicates` seçildi (Tablo 22).

**Sensör başına olay sayısı (tekilleştirilmiş, 14 gün).** 200 sensör, en az 9.484, medyan 15.162,5, en çok 15.481; en az/medyan 0,6255, en çok/medyan 1,02 (15.481 / 15.162,5 = 1,021). Hacim çarpıklığı yok ama iki kümelenme var: **6 sensör medyanın ≈%63'ünde** (sensor-062: 9.484, 0,625; sensor-124, -186, -093, -031, -155: 9.523-9.618, 0,628-0,634), **sonraki 4 sensör ≈%91'inde** (sensor-029, -174, -145, -058: 13.781-13.861, 0,909-0,914). Yorum (hipotez, ayrıca doğrulanmadı): ilk altısı sessiz sensör (üçte biri kadar olay eksik), sonraki dördü kayıplı sensör (yaklaşık %9 eksik) kalıbına uyuyor. Bu, "sıfır kayıp" sınırıyla ilgili bir veri-kaybı adayıdır: kayıp kaynakta mı (üretici) bizim hattımızda mı ayırmak için üreticinin sensör başına gönderdiği sayı gerekir; bizde yok.

**Anomali yoğunlaşması (çarpık veri).** Anomali = sensörün kendi ortalamasından 3σ'dan uzak sıcaklık ya da titreşim. 2.992.700 olayın 11.975'i (%0,400) anomali. En çok anomali üreten 10 sensör anomalilerin **%29,4**'ünü üretiyor (eşit dağılsaydı %5,00); bu 10 sensör sensor-060…069 ve hepsi TX-200 (oranları %2,33-2,51; en yüksek sensor-069 383/15.259, %2,51). Yani çarpıklık sensör hacminde değil anomali payında; Bölüm 10.2 tablosundaki dört kusur satırı ve Şekil 6 ile tutarlı.

## 10.3 Kirli veri tablosu (Adım 6 ve 8)

**Tablo 22 — Kirli veri kararları**

| Kusur | Adet | Ne yaptık | Neden | Alternatif (neden değil) |
|---|---|---|---|---|
| Bütün alanları aynı tekrar | 6.116 | atıldı (`dropDuplicates`) | aynı olay iki kez sayılırsa sayımlar şişer; üreticinin bildirdiği sayıyla eşleşti; `sensor_id + olay_zamani` aynı ama değer farklı 30 satır (15 anahtar) var, anahtar-bazlı ayıklama bunları bozardı | `sensor_id + olay_zamani` ile ayıklamak: IoT'de kimlik alanı yok, aynı sensör aynı zamana farklı ölçüm üretebilir |
| `sensor_id` (ya da `olay_zamani`) boş | 1.184 (ham: 1.188 = 600 eksik + 588 null) | karantina tablosu `s3a://islenmis/iot_karantina/` | sensörü bilinmeyen satır hiçbir sensöre atfedilemez ama kanıt olarak durmalı | silmek: kayıp izlenemez ("hiçbir olay kaybolmamalı" ile çelişir); düzeltmek mümkün değil |
| `bolge` boş | 1.187 (ham: 1.191 = 589 eksik + 602 null) | `sensorler.csv`'den dolduruldu (`sensor_id` ile join) | bölge sensörün sabit özelliği; boyut tablosundan kesin bilinir | atmak: sağlam ölçümleri boşuna kaybettirirdi |
| `sicaklik` / `nem` / `titresim` boş | 1.155 / 1.238 / 1.167 (ham: 1.157 = 582 + 575 / 1.243 = 607 + 636 / 1.170 = 591 + 579) | satır kaldı; o ölçüm yalnızca kendi ortalamasına girmedi | diğer ölçümler geçerli; null'ı 0 yazmak ortalamayı bozardı | ortalamayla doldurmak: anomali tespitini yumuşatırdı |

Ham-tekilleştirilmiş farkı: ham sayımlar (`kanit/a6-kirli.txt`) tekrarlar atılmadan alındığı için 2 ila 5 büyüktür; satır başına bakınca en az bir alanı kusurlu 5.949 satırın bir kısmı tekrar olduğundan tekilleştirmeden sonra azalır. "Eksik" (anahtar yok) ile "null" (anahtar var, değer yok) payları yaklaşık yarı yarıya olup işleme kararını değiştirmedi. Kontrol: 3.000.000 − 6.116 − 1.184 = 2.992.700 (hesap); olcumler.csv "temiz olay sayısı" 2.992.700 ile tutuyor.
Akışta kirli kayıt şimdilik filtreleniyor (`akis_hatti.py` içinde TODO: atmak yerine ayrı sayma). Karar: akışta anahtarı ya da zamanı boş kayıt pencerelenemediği için atılır (`olaylar` filtresi); sayısı `a11_olc.py` çıktısındaki "Kafka'da kirli kayıt" satırında ayrıca ölçülür (%50 geç veri koşusunda 48 / 148.289 = %0,03, `kanit/a11-gec-50.txt`). Akış `sensor_id`'ye göre gruplandığı için `bolge` boş olması sonucu etkilemez; toplu hattaki doldurma (`sensorler.csv` join) akışta yapılmadı.

## 10.4 Grafikler ve bulgular (T1, T2)

![Bölge × Türkiye saati: ortalama sıcaklık ve titreşim (T1)](../analiz/grafik_t1_bolge_saat.png)

**Şekil 5 — T1, bölge × günün saati.** Bulgu: tüm 7 bölgede günlük sıcaklık tepesi Türkiye saatiyle 15:00'te ve günlük genlik 8,05–8,17 °C; titreşim ortalaması en yüksek 20:00'de (0,2217), en düşük 11:00'de (0,2068) (`analiz/grafik_bulgulari.md`, `analiz/sonuc_t1_bolge_saat.csv`).

![Sensör ve model başına anomali oranı (T2)](../analiz/grafik_t2_anomali.png)

**Şekil 6 — T2, anomali sıklığı.** Bulgu: TX-200'ün model düzeyindeki %1,17 oranı (diğer dört model %0,29–0,30) modelin tamamından değil `sensor-060…069` aralığındaki 10 sensörden geliyor (%2,40; tek tek %2,33–2,51); TX-200'ün kalan 14 sensörü %0,29 ile diğer modellerle aynı düzeyde, yüksek grup dışındaki en yüksek sensör %0,42 (`analiz/grafik_bulgulari.md`, `analiz/sonuc_t2_sensor_anomali.csv`).
- İsteğe bağlı: akış çıktısından dakika başına olay sayısı. **[BEKLİYOR: Ozan, opsiyonel]**

---

# 11. Bu sistem nerede kırılır? (Z11)

Kırılma noktaları kendi hattımıza özgüdür. "Belirti" sütunu denenen satırlarda **gerçekte gözlenen** sonucu (kanıt dosyasıyla), denenmeyen satırlarda "Denenmedi — beklenen: …" yazar; denenmemiş satır sonuç gibi sunulmaz. Denenen: satır 1, 2, 3, 4, 5, 7 (8 noktadan 6).

**Tablo 23 — Kırılma noktaları**

| # | Kırılma noktası | Tetikleyen | Belirti (neye bakınca; gözlenen ya da beklenen) | Ne yaparız (üretimde) | Durum / kanıt |
|---|---|---|---|---|---|
| 1 | Tek Kafka düğümü, RF=1 | `docker compose stop kafka` | **Gözlendi (60 s kesinti, 2 deneme):** üretici durmadı, olayları bellekte tutup Kafka dönünce gönderdi (kayıp 0). Akış işi 1. denemede **düştü** (yığın Kafka'yı 60 s'den uzun bekledi → `TimeoutException`, `STREAM_FAILED`), 2. denemede yığın 71 s sürüp tamamlandı, iş **sürdü**. Checkpoint'ten yeniden başlatınca 41.401 olayda eksik 0, fazla 0, iki kez yazılan pencere 0 | 3 düğüm RF=3, `min.insync.replicas=2` (tek aracı kaybı kesinti olmaz); akış işini otomatik yeniden başlatan denetleyici; üreticide kesinti süresine yetecek tampon/zaman aşımı | Denendi (ana makine): `kanit/kirilma-deneyi-kafka.txt`, `kanit/a11-kafka-durdurma.txt`, `kanit/uretici-kafka-durdurma.txt`; `olcumler.csv` etiket `kafka-durdurma` |
| 2 | Tek S3 düğümü; atomik rename yok | `docker compose stop s3` 3.000.000 satırlık `overwrite` yazarken (yazma görevlerinden 2'si, Parquet-60'ta 11'i bitince) | **Gözlendi:** ≈83 s kesintide iş **düşmedi**: görevler bekledi (başarısız görev 0), S3 dönünce sürdü; yazma 13–18 s yerine 180,5 s (Delta) / 113,6 s (Parquet) sürdü, iki tablo da yeni sürümle tam. 5 dk kesintide iş ≈111–113 s sonra `UnknownHostException: s3` ile **düştü** (yerel kipte görev yeniden denenmez): Delta önceki sürümü eksiksiz okudu (3.000.000 satır, `surum=1`); çıplak Parquet klasörü **boş** kaldı (eski veri silinmiş, yenisi yok → veri kaybı) | çoğaltmalı nesne deposu (S3 bölgesel); işi yeniden deneyen iş planlayıcı (görev yeniden denemesi > 1); yazmayı Delta ile yap, çıplak `overwrite` kullanma | Denendi (ana makine): `kanit/kirilma-deneyi-s3-delta-60.txt`, `-delta-300.txt`, `-parquet-60.txt`, `-parquet-300.txt`; `olcumler.csv` adım 14 Z11 `s3-durdur-*`; betik `is/z11_s3_durdur.ps1` |
| 3 | Watermark ↔ 30 s uyarı çelişkisi; geç veri %50 | `uretici.py --gec-orani 0.5` (olayların yarısı 30 s–10 dk geç) | **Gözlendi:** A katmanının watermark'ıyla (30 s; deneyde `append` modunda) sayıma girmeyen pay **%46,11** (66.392 / 144.000 olay, `a11_olc.py` çıktısında `[wm30] eksik (sayıma girmeyen)`); 12 dk watermark **0 eksik (%0)**, ikisinde de aynı pencere iki kez yazılmış 0; bedeli yazım gecikmesi: ortanca 780 s (wm12) ↔ 90 s (wm30) | geç veriyi ayrı çıkışa yaz (yan çıktı); uyarı için kısa, doğruluk için uzun watermark'lı iki katman; geç olayın oranını izleyip watermark'ı buna göre ayarla | Denendi (Furkan makinesi): `kanit/kirilma-deneyi-gec05.txt` (= `kanit/a11-gec-50.txt`), `kanit/akis-gec-50.txt`, `kanit/uretici-gec-50.txt`; `olcumler.csv` etiket `gec-50`; komutlar `analiz/z11-gec05-komutlar.md`. Konu 3 bölümlü (kit varsayılanı); sonraki Adım 11 koşuları N = 6 ile |
| 4 | Tepe yük (kart 8× = 480.000 olay/s; kit çok daha küçük hızda yetişemez) | `uretici.py --hiz` 200 → 500 → 1000 → 2000 → 5000, her biri 60 s (B katmanı, S3/Delta çıkışı) | **Gözlendi: kırılma yok.** Bütün yığınlarda işlem hızı girişin ≈2 katı, yığın süresi 11,9–15,2 s (tetik 30 s), "falling behind" 0; en yüksek giriş 4.621 olay/s'de işlem 9.489 olay/s. Kitin sınırı bu hızın üstünde; kartın tepesi bunun ≈104 katı | bölüm ve yürütücü artır, otomatik ölçekleme, geri basınç (`maxOffsetsPerTrigger`) | Denendi (ana makine): `kanit/kirilma-deneyi-tepe.txt` (betik `analiz/a11_tepe.py`); `olcumler.csv` `[tepe…]` satırları. Sınır: üretici 5000 isteğinde ≈4.943 olay/s'ye çıktı; daha yüksek hız tek üreticiyle denenmedi |
| 5 | Spark sürücü yığını (`spark.driver.memory=1g`, `local[*]`) | `is/a6_kirli.py` (3.000.000 satırı `persist` + `dropDuplicates`) varsayılan 1 GB sürücü belleğiyle | **Gözlendi (istenmeden):** Furkan'ın makinesinde (Docker 7,6 GB) `OutOfMemoryError: Java heap space`, görev 1 kez başarısız, çıkış kodu 52; `--driver-memory 2g` ile tamamlandı. Bu yapılandırma sınırıdır, Docker belleği değil; "iki işi aynı anda başlatma" denenmedi (tasarım kararı: aynı anda tek Spark işi) | bellek payı ölçüyle verilir, ham veriyi çeken işe ayrı yürütücü; kümede yürütücü bellek sınırı | Denendi: `kanit/kirilma-deneyi-bellek.txt` (hata), `kanit/a6-kirli.txt` (başarılı koşu) |
| 6 | Checkpoint kaybı | `_checkpoint/` silinir, iş `--baslangic latest` ile başlar | **Denenmedi — beklenen:** olay kaybı (eksik > 0) ya da çift işleme | checkpoint'i dayanıklı depoda tut, silmeyi engelle | Denenmedi; planlanan deney yok (isteğe bağlı, `adim11-komutlar.md` §4.5) |
| 7 | Akış işi çöküşü | `pkill -9 -f SparkSubmit` (B katmanı, 5. dakikada), 1,5 dk sonra aynı komutla yeniden başlatma | **Gözlendi:** iş checkpoint'ten devam etti, ilk yığın biriken 10.062 olayı işledi; 54.312 olayda **eksik 0, fazla 0, iki kez yazılan pencere 0**; Delta sürümleri 0–25 kesintisiz | işi otomatik yeniden başlatan bir denetleyici (kümede yeniden başlatma politikası), checkpoint dayanıklı depoda | Denendi (ana makine): `kanit/a11-yeniden-baslatma.txt`, `-tarihce.txt`, `kanit/uretici-yeniden-baslatma.txt`; `olcumler.csv` etiket `yeniden-baslatma` |
| 8 | Kafka karma dengesizliği bölüm artınca | bölüm sayısını 12'ye çıkarmak | **Ölçüldü (deney değil, risk):** en yüklü bölüm ÷ ortalama 1,35 (crc32) | anahtar tuzlama ya da daha az bölüm | `kanit/a7-bolumleme.txt` |

**Denenen kırılma: geç veri %50.** Üretici 147.958 olay gönderdi (`uretici-gec-50.txt`); Kafka'da 148.289 mesaj vardı (+331 tekrar, 48 kirli; tekil geçerli 147.910, `a11_olc.py` çıktısının başı). Aynı akıştan iki Delta tablosu yazıldı: 12 dk watermark'lı doğruluk katmanı (`wm12`) ve 30 s watermark'lı deney katmanı (`wm30`, A katmanının ayarı). **Ne gördük:** `wm12` kapanmış 23 pencerede olması gereken 90.837 olayın tamamını saydı (eksik 0, %0); `wm30` kapanmış 34 pencerede 144.000 olayın yalnızca 77.608'ini saydı, **66.392'si (%46,11) sayıma girmedi**; geç gelen olay watermark'ın gerisinde kaldığı için atıldı. İki tabloda da aynı pencere iki kez yazılmadı (0) ve ayıklanamayan tekrar yok. Bedel gecikmede: pencere sonundan yazıma kadar ortanca süre `wm12`'de 780 s, `wm30`'da 90 s (%95'lik: 780 s ve 480 s). **Neye baktık:** `a11_olc.py --etiket gec-50` çıktısında `[wm30] eksik (sayıma girmeyen)` ve `[wm12] ... yazım gecikmesi` satırlarına (`kanit/a11-gec-50.txt`); sayılar `olcumler.csv`'de `[gec-50/wm30]` ve `[gec-50/wm12]` satırlarında. **Gerçek sistemde ne yapardık:** hızlı uyarıyı kısa watermark'lı katmanda tutar, yanlış görünen sayımı "geçici" diye işaretler; kesin sayı için uzun watermark'lı ikinci katman (ya da geç olayları ayrı bir çıkışa yazıp düzeltme) kurar, geç olay oranını sürekli ölçüp watermark'ı buna göre seçerdik. Hangisinin doğru olduğu iş sorusuna bağlıdır: 30 s'lik uyarı gecikmesi ile doğru sayım arasında bir seçim yapılır, ikisi birden bedelsiz olmaz. **Sınırlar:** (1) Pencere karşılaştırması koşu başlamadan önce üretilmiş geç olayların düştüğü pencereleri de içerir (`EKIP_NOTLARI.md`, 9 Aralık 22.40 notu: Reyhan); bu yüzden `wm30` eksiği gerçek payı bir miktar abartabilir. (2) 12 dk watermark'lı katmanda ilk pencere ancak yaklaşık 13. dakikada kapandığından koşunun son yaklaşık 12 dakikası karşılaştırılmadı; bu yüzden iki katmanın kapanmış pencere sayıları farklıdır (23 ve 34). (3) Tek koşu, tek makine (Furkan), konu 3 bölümlü. 

**Denenen kırılma: toplu iş yazarken S3'ün durması.** 3.000.000 ham olay önce `surum=1` olarak yazıldı, sonra aynı veri `surum=2` olarak `overwrite` ile üzerine yazılırken, yazma aşamasında 16 görevin 2'si (Parquet-60'ta 11'i) bitince `docker compose stop s3` verildi. Kesinti iki uzunlukta (60 s ve 300 s hedefi), Delta ve çıplak Parquet için ayrı ayrı denendi (4 koşu, `is/z11_s3_durdur.ps1`). Not: `docker compose stop` kapsayıcıya 10 s düzgün kapanma süresi tanıdığı için S3 komuttan ≈11 s sonra tamamen durdu. **Ne gördük:** Kısa kesintide (durdurma komutundan yeniden sağlıklı olmaya ≈83 s) iş düşmedi: görevler bekledi (Delta-60'ta 2/16, Parquet-60'ta 11/16 bitmişti), başarısız görev 0; S3 dönünce iş kaldığı yerden sürdü. Yazma Delta'da 180,5 s, Parquet'te 113,6 s sürdü (kesintisiz 13–18 s); iki tablo da yeni sürümle tam okundu. Uzun kesintide iş durdurma komutundan ≈111 s (Delta) ve ≈113 s (Parquet) sonra `AWSClientIOException … UnknownHostException: s3` ile düştü: kapsayıcı durunca Docker'ın iç DNS'i `s3` adını çözemiyor, S3 istemcisi yeniden denemeleri tüketiyor, Spark yerel kipte görevi bir kez denediği için (`failed 1 times`) bütün işi iptal ediyor. Bu noktada iki biçim ayrıştı: Delta önceki sürümü eksiksiz okudu (3.000.000 satır, hepsi `surum=1`; kesilen yazmanın 2 yarım dosyası günlükte olmadığından görünmedi, geçmişte yalnız v0); çıplak Parquet klasörü **tamamen boş** kaldı: `overwrite` eski dosyaları yazmaya başlamadan silmişti, yeni dosyalar `_temporary/` altında kalıp iş iptalinde temizlendi → okunamıyor (`UNABLE_TO_INFER_SCHEMA`), **veri kaybı**. **Neye baktık:** betiğin 10 s'de bir Spark UI'dan aldığı aşama durumuna (bitmiş/çalışan/başarısız görev, yazılan MiB), işin hata satırlarına ve ardından tabloyu okuyan denetime (`kanit/kirilma-deneyi-s3-*.txt`); sayılar `olcumler.csv`'de `[delta/s3-durdur-60]` … `[parquet/s3-durdur-300]` satırlarında. **Gerçek sistemde ne yapardık:** nesne deposunu çoğaltmalı kurardık (tek düğüm tek hata noktası); iş planlayıcıda görev ve iş yeniden denemesi açık olurdu (kümede `spark.task.maxFailures` > 1); toplu çıktıyı çıplak `overwrite` ile değil Delta ile yazardık, çünkü kesinti uzadığında bile okuyucu son tutarlı sürümü görür ve iş güvenle yeniden çalıştırılabilir (idempotent). **Sınırlar:** (1) Eşik ≈83 s ile ≈111 s arasında bir yerde; ara süreler denenmedi. Eşiği istemci ayarları (Hadoop S3A yeniden deneme sayısı ve aralığı, AWS SDK yeniden denemesi) belirler, kitin varsayılanları kullanıldı. (2) Kitin günlük düzeyi Hadoop'u yalnızca `error`'da gösterdiği için yeniden denemeler görünmüyor; bekleme Spark UI'daki görev sayılarından okunuyor. (3) Kesinti "kapsayıcı yok" (DNS çözülmüyor) biçiminde; ağ bölünmesi ya da yavaş S3 farklı davranabilir. (4) Her durum için tek koşu, ana makinede.

**Denenen kırılma: Kafka'nın durması.** B katmanı (`--watermark-b "3 minutes"`) çalışırken üretici 10 dk saniyede ~100 olay gönderdi; 3. dakikada `docker compose stop kafka`, 60 s sonra `docker compose start kafka` verildi (konu 6 bölüm, RF=1; deney iki kez yapıldı). **Ne gördük:** Üretici iki denemede de durmadı: librdkafka `Connection refused` ve `Failed to resolve 'kafka:29092'` yazıp olayları bellekte tuttu, Kafka dönünce gönderdi. 2. denemede gönderilen 59.190, tekrar 119, Kafka'daki mesaj 59.309: üreticiden Kafka'ya kayıp yok. Akış işinin sonucu zamanlamaya bağlı çıktı. 1. denemede yığın kesintinin başında başladı ve Kafka'yı 60 s'den uzun bekledi; Kafka döndükten 1 s sonra 6 bölümün hepsi için `TimeoutException: Timeout of 60000ms expired before the position … could be determined` geldi, yerel kipte görev bir kez denendiği için sorgu `STREAM_FAILED` ile **düştü**. 2. denemede yığın kesintinin 20. saniyesinde başladı, Kafka'yı ≈41 s bekledi, 71 s'de tamamlandı ("falling behind" uyarısı); sonraki yığın biriken 8.870 olayı işledi, iş **sürdü**. Ardından iş durdurulup aynı komutla checkpoint'ten başlatıldı: kesintiyi kapsayan 9 kapanmış pencerede olması gereken 41.401 olayın tamamı sayıldı (eksik 0, fazla 0, aynı pencere iki kez yazılmış 0). **Neye baktık:** üretici çıktısındaki librdkafka satırları ve toplam (`kanit/uretici-kafka-durdurma.txt`), akış işinin `--ilerleme` satırları ve hata günlüğü, `a11_olc.py --etiket kafka-durdurma` (`kanit/a11-kafka-durdurma.txt`); hepsi `kanit/kirilma-deneyi-kafka.txt`'de. **Gerçek sistemde ne yapardık:** Kafka'yı 3 aracı, RF=3, `min.insync.replicas=2` ile kurardık; tek aracının durması kesinti olmazdı. Akış işini düştüğünde kendiliğinden yeniden başlatan bir denetleyici (küme yöneticisinin yeniden başlatma politikası) kurardık: deney, işin checkpoint'ten kayıpsız döndüğünü gösterdi, eksik olan otomatik yeniden başlatma. Üreticinin teslim zaman aşımını beklenen en uzun kesintiye göre seçerdik. **Sınırlar:** (1) Kesinti yalnız 60 s; üreticinin varsayılan zaman aşımını (5 dk) aşan kesinti denenmedi, orada olay kaybı beklenir. (2) 1. denemede betik konuyu sonraki adımda sildiği için o denemenin kurtarması ölçülemedi; kurtarma ölçümü 2. denemeden. (3) Kesinti "kapsayıcı yok" biçiminde; ağ bölünmesi denenmedi. (4) Ana makine, tek koşu (her davranış için).

---

# 12. Yapay zekâ kullanım beyanı (Z12)

Kural: proje kodu serbest, beyan zorunlu (hangi araç, hangi adımda, ne kadarı; yönerge [1]).

**Tablo 24 — Yapay zekâ kullanımı**

| Araç | Adım / iş | Ne kadarı | Kim |
|---|---|---|---|
| Claude Code (Claude Opus yönetici; kod ve metni yazan Claude Sonnet alt-ajanları) | `is/a6_kirli.py`, `analiz/z1_olcek.py`, `analiz/grafikler.py`, rapor iskeleti ve derleme (`rapor/rapor.md`, `rapor/eksikler.md`), `analiz/z11-gec05-komutlar.md`, Docker Desktop arıza giderme, `a6_kirli` bellek hatası teşhisi | kodun ve rapor iskeletinin büyük kısmı YZ taslağı; sayılar betik çıktılarından alındı, kararlar ve bulgular Furkan tarafından kontrol edildi (ör. T2 bulgusu düzeltildi). **[BEKLİYOR: Furkan oran onayı (yüzde)]** | Furkan |
| Claude Code (Claude Opus) | Kit kurulumu ve Windows düzeltmeleri (s3 sağlık denetimi), `is/ortak.py`, Adım 6 (`a6_bicim.py`, `a6_duzen.py`), Adım 8 (`toplu_is.py`, `a8_performans.py`, explain yorumu, Spark UI görüntüleri), Adım 10 (`a10_delta.py`, `a10_kes.py`, `a10_kes.sh`), Z11 S3 deneyi (`z11_s3_durdur.ps1`), Adım 9 servis deposu (`servis_hazirla.py`, `servis_yukle.py`), Adım 12 pano (`pano.py`), Z0 omurga şeması (`mimari_ciz.py`) ve garanti tablosu, Kafka bölüm hızı ölçümü (`a11_kafka_perf.py`), ön toplama ölçümü (`a4_on_toplama.py`), sunum taslağı (`sunum/sunum.html`), ölçümlerin ana makinede çalıştırılması, rapor 3 (Şekil 1, Tablo 4), 6 (Tablo 15), 5.2–5.3, 9.1–9.2, Şekil 1–4 ve Z11 S3 satırı, `EKIP_NOTLARI.md` | kodun ve bu bölümlerin metninin tamamına yakını YZ ile yazıldı ve çalıştırıldı; iş sırası ve kararlar Reyhan'ın yönlendirmesiyle; sayılar betik çıktılarından alındı. **[BEKLİYOR: Reyhan oran onayı (yüzde) ve neyi kendisinin doğruladığı]** | Reyhan |
| Claude (Anthropic; claude.ai sohbeti ve masaüstü uygulaması) | `akis_hatti.py`, `a7_bolumleme.py`, `a11_olc.py`, `adim11-komutlar.md` | Bu dosyaların kodunun ve metninin taslağı YZ ile yazıldı, Reyhan'ın makinesinde çalıştırılıp düzeltildi; kararlar (iki katman, bütün alanlara göre tekrar, bölüm sayısı) Ozan'ın onayıyla. **[BEKLİYOR: Ozan oran onayı (yüzde)]** | Ozan |

Mimari kararların gerekçeleri ölçümlerle ekip tarafından doğrulanmıştır; YZ çıktısı olduğu gibi benimsenmemiştir. **[BEKLİYOR: bütün sayıların `kanit/olcumler.csv` ve `kanit/*.txt` ile son karşılaştırması (Adım 16.5) — Furkan]**

---

# 13. Katkı beyanı

**Tablo 25 — Katkı beyanı**

| Üye | Yaptığı işler | Onay (imza / tarih) |
|---|---|---|
| Reyhan | Depolama ve toplu hat: Z2, Z4, Z5, Z7; ölçüm makinesi (kit kurulumu, bütün ana makine ölçümleri), toplu veri üretimi, Delta; Z11 S3 durdurma deneyi; Z6 servis deposu (MongoDB), Z9 pano ve Z0 şema + garanti tablosu (sahipsiz kalemlerden üstlenildi). Teslimler: `is/ortak.py`, `is/a6_bicim.py` + `kanit/a6-bicim.txt`, `is/a6_duzen.py` + `kanit/a6-duzen.txt`, `is/toplu_is.py` + `kanit/explain-*.txt`, `kanit/explain-yorum.md`, `kanit/spark-ui-*.png`, `is/a8_performans.py` + `kanit/a8-performans.txt`, `is/a10_delta.py` + `kanit/a10-delta.txt`, `is/a10_kes.py`, `is/a10_kes.sh` + `kanit/a10-kes-*.txt`, `is/z11_s3_durdur.ps1` + `kanit/kirilma-deneyi-s3-*.txt`, `is/servis_hazirla.py` + `is/servis_yukle.py` + `kanit/servis-mongo.txt`, `is/pano.py` + `analiz/pano.html` + `kanit/pano-1.png`, `analiz/mimari_ciz.py` + `kanit/mimari.svg` + `kanit/mimari.png` + `kanit/surumler.txt`, `is/a11_kafka_perf.py` + `kanit/a11-kafka-perf.txt`, `sunum/sunum.html` + `sunum/BSM461_Proje_1A_B221210068_sunum.pdf`, `kanit/ortam.png`, `kanit/olcumler.csv` (ana makine satırları), rapor 3, 5, 7 ve 9 | **[BEKLİYOR: Reyhan onayı]** |
| Ozan | Akış ve servis: Z3, Z6, Z8, Z9; Kafka, `akis_hatti.py`, bölümleme, servis deposu/pano | **[BEKLİYOR: Ozan onayı]** |
| Furkan | Veri kalitesi ve bulgular, rapor: Z1, Z10; Adım 3 (veri sözlüğü, dört soru, KVKK); Z11 `--gec-orani 0.5` deneyi (`analiz/z11-gec05-komutlar.md`; sonuç `kanit/kirilma-deneyi-gec05.txt`) ve bellek hatası (`kanit/kirilma-deneyi-bellek.txt`); Z11 tablosunun derlenmesi. Teslimler: `is/a6_kirli.py` + `kanit/a6-kirli.txt` (ana makine) ve `kanit/a6-kirli-furkan.txt` (kendi makinesinde doğrulama), `analiz/z1_olcek.py` + `kanit/z1-olcek.txt`, `analiz/grafikler.py` + grafik PNG'leri (`analiz/grafik_*.png`), `kanit/kirilma-deneyi-bellek.txt`, `kanit/adim3-ornek-olaylar.txt`, `rapor/rapor.md`, `rapor/eksikler.md` | **[BEKLİYOR: Furkan onayı]** |

Ortak: Z0, Z11. **[BEKLİYOR: katkı beyanının raporun son sayfasında ve SABIS'te yüklenmesi — Herkes]**

---

# Ekler

## Ek A — Ortam kanıtı
`kanit/ortam.png` (PowerShell: `docker compose ps` 4 kapsayıcı, kafka ve s3 healthy; `dogrula.py` + `dogrula_spark.py`, hiç ❌ yok) ve `kanit/ortam.txt`: Kafka yaz→oku, S3 kovalar, DuckDB s3:// Parquet, Spark → S3 Parquet (1000 satır), Delta (4 sürüm, zaman yolculuğu), Spark → Kafka: hepsi ✅.

## Ek B — Veri sözlüğü (Adım 3)

Kaynak: `uretici.py --sablon iot`; Kafka mesajı JSON; `is/akis_hatti.py` içindeki `SEMA`. Kit ve üretici birim yazmıyor (`araclar/uretici.py`, `BOLGE_SICAKLIK` ve iot şablonu); aşağıdakiler kodun ima ettiği birimlerdir. Sıcaklık: bölge tabanları 12–30 ve gündüz/gece sinüsü ±4 olduğundan °C kabul edilir (nem `70 − taban + (s mod 7)` formülüyle, bölge sıcaklığı arttıkça düşen % bağıl nem gibi davranır). Titreşim: üretici birim vermiyor; g (yerçekimi ivmesi) varsayıldı, yalnızca göreli okunmalıdır (normal ≈0,2, anomali 1,5–4,0).

**Tablo 26 — Olay tablosu** (Kafka konusu `sensorler`; `s3://ham/iot/tarih=…/`)

| Alan | Tip | Anlam | Örnek / aralık (kaynak) |
|---|---|---|---|
| `olay_zamani` | STRING (zaman damgası metni); Spark'ta TIMESTAMP'e çevrilir | ölçümün alındığı an (olay zamanı; geç olayda gönderim anından önce) | `2026-12-09 19:03:04` (`akis-a-ilk-deneme.txt`, `sensor-074` son görülme) |
| `sensor_id` | STRING | sensör kimliği, Kafka anahtarı | `sensor-074`; `sensor-001`…`sensor-200` (200 sensör) |
| `bolge` | STRING | sensörün bölgesi | Akdeniz, Marmara, Ege, Karadeniz, İç Anadolu, Doğu Anadolu, Güneydoğu (`sonuc_t2_sensor_anomali.csv`) |
| `sicaklik` | DOUBLE | sıcaklık | normal: bölge ortalamaları 11,3–29,0 (`a1-esik.txt`); anomali örneği 50,97 (`akis-a-ilk-deneme.txt`, `sensor-118`) |
| `nem` | DOUBLE | bağıl nem | örnekler 46,4–70,0 (`akis-a-ilk-deneme.txt`, pencere maksimumları) |
| `titresim` | DOUBLE | titreşim şiddeti | normal 0,2–0,32; anomali örneği 2,492 (`sensor-118`) |

**Tablo 27 — Boyut tablosu `sensorler.csv`** (`s3://ham/boyut/iot/`, 200 satır)

| Alan | Tip | Anlam | Örnek |
|---|---|---|---|
| `sensor_id` | STRING | birleştirme anahtarı | `sensor-069` |
| `bolge` | STRING | sensörün bölgesi (boş `bolge`'yi doldurur) | Güneydoğu |
| `model` | STRING | cihaz modeli: TX-200, TX-100, SN-10, SN-12, KM-5 | TX-200 |
| `kurulum_yili` | INT | kurulum yılı | 2020 |

(Örnek satır: `sensor-069`, Güneydoğu, TX-200, 2020 — `analiz/sonuc_t2_sensor_anomali.csv`.)

## Ek C — Ek ölçümler
Tam ölçüm defteri: `kanit/olcumler.csv`. Ek dosyalar: `kanit/explain-*.txt`, `kanit/a6-*.txt`, `kanit/a7-bolumleme.txt`, `kanit/a8-performans.txt`, `kanit/z1-olcek.txt`, `kanit/spark-ui-*.png`.

## Ek D — Kaynakça
Yalnızca rapor metninde gerçekten atıf yapılan kaynaklar:

1. BSM 461 Büyük Veriye Giriş — Dönem Projesi Ödevi yönergesi (`Proje-Odevi.pdf`): Adım 3 (dört soru), Bölüm 4 bileşen tanımları (Z0–Z12), Z12 yapay zekâ beyanı kuralı.
2. BSM 461 proje kiti: https://github.com/sumeyyekaynak/bsm461-proje-kit (`README.md` §8 tek bilgisayar sadeleştirmeleri; `docker-compose.yml`, `uretici.py`, `dogrula*.py`). Bölüm 3'te ve ortam doğrulamasında (Ek A) kullanıldı.
3. H1 ders notu — Veri Tek Makineye Sığmadığında (BSM 461, Hafta 1): §5 (1 TB okuma hızları: HDD, SATA SSD, NVMe, ağ), §7 (tek makine sınırları ve bantlar); Bölüm 4'te kullanıldı.
