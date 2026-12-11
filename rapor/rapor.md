<!-- KAPAK -->
- **Grup kodu:** B221210068
- **Şube:** 1A
- **Şablon:** IoT (sensör telemetrisi ve anomali)
- **Üyeler:** B231210002 Didem Reyhan Akan<br>B221210068 Ozan Aydoğan<br>B231210090 Furkan Bağcı
- **Depo:** https://github.com/Puelvo/BSM461_Proje_1A_B221210068
- **Teslim commit kimliği:** **[BEKLİYOR: `git rev-parse teslim` çıktısı, 11 Aralık 23.59'dan önce — Herkes]**

**Tablo 1 — Senaryo kartı** (kanit: senaryo.txt; `senaryo.py --grup B221210068 --sablon iot` çıktısı)

| Koşul | Değer |
|---|---|
| Ortalama hız | 60.000 ölçüm/s |
| Tepe yük | en yoğun saatte ortalamanın 8 katı (480.000 ölçüm/s) |
| Uyarı süresi | akış sorusunun cevabı en geç 30 s |
| Geç veri | olayların %15'i en fazla 10 dk geç |
| Kayıp sınırı | sayıma girmeyen (geç kalıp atılan) hiçbir olay olmamalı |
| Saklama | ham veri 1095 gün |
| Servis sorgusu | p99 ≤ 50 ms |
<!-- /KAPAK -->

# 2. Özet

200 sensörün (7 bölge) sıcaklık, nem ve titreşim ölçümünü işleyen bir telemetri sistemi kurduk. Hız katmanında olaylar Kafka'dan Spark Structured Streaming ile işlenir. Doğruluk katmanında ham veri S3 uyumlu nesne deposunda (SeaweedFS) Parquet ve Delta olarak saklanır. Sistem tek bilgisayarda Docker ile çalışır; kitin tek bilgisayar sadeleştirmeleri Bölüm 3'te listelenmiştir.

Projenin cevapladığı dört soru (yönerge [1], Adım 3):

- **A1 (akış):** Hangi sensör son 10 dakikada eşiğin dışına çıktı? Uyarı en geç 30 s içinde çıkmalıdır (`is/akis_hatti.py`, A katmanı, `a_uyari` sorgusu; Bölüm 8).
- **A2 (akış):** Hangi sensör sustu, yani son görülme anı çok eskide kaldı? (`a_sensor_sagligi` sorgusu; Bölüm 8.)
- **T1 (toplu):** Bölge bazında günün saatine (Türkiye saati) göre ortalama sıcaklık ve titreşim deseni nedir? Sonuç 7 bölge × 24 saat = 168 satırdır (`is/toplu_is.py`, `analiz/sonuc_t1_bolge_saat.csv`).
- **T2 (toplu):** Sensör ve model başına anomali sıklığı nedir? Ölçüm sensörün kendi ortalamasından 3σ'dan fazla uzaktaysa (sıcaklık ya da titreşim) anomalidir. Sonuç 200 satırdır (`analiz/sonuc_t2_sensor_anomali.csv`).

İki akış sorusu farklı türdedir (eşik aşımı ve sessizlik), iki toplu soru da (zaman deseni ve sensör/model kalitesi).

**En önemli üç bulgu**

1. Anomali fazlası modelden değil 10 sensörden geliyor: `sensor-060`…`sensor-069` %2,40 (tek tek %2,33–2,51); TX-200'ün kalan 14 sensörü %0,29 ile diğer modellerle aynı düzeydedir. Model düzeyinde TX-200 %1,17, diğer dört model %0,29–0,30 görünür; bu bir bileşim etkisidir (kanit: grafik_bulgulari.md, olcumler.csv T2 satırları, sonuc_t2_sensor_anomali.csv).
2. `sensor_id` hacim bakımından çarpık değildir (en büyük/medyan 1,02), ancak Kafka bölümlemesinde bölüm sayısı arttıkça dengesizlik büyür: crc32 ile 3, 6 ve 12 bölümde 1,09 → 1,22 → 1,35 (kanit: a7-bolumleme.txt).
3. Geç veri %50 iken A katmanının 30 s watermark'ı olayların %46,11'ini (66.392 / 144.000) sayıma sokmuyor. 12 dk watermark hiçbirini kaçırmıyor (%0), ama sonuç pencere sonundan ortanca 780 s sonra yazılıyor (30 s'lik katmanda 90 s). Yani 30 s uyarı ile sıfır kayıp birlikte sağlanamıyor (kanit: a11-gec-50.txt, kirilma-deneyi-gec05.txt; tek koşu). Kartın %15'lik koşusu Tablo 16'dadır: 30 s'lik katmanda %13,96 kayıp.

# 3. Mimari (Z0)

![Omurga şeması: kurulan sistem, bileşenler ve sürümleri](../kanit/mimari.png)

**Şekil 1 — Omurga şeması (kurulan sistem).** Her kutuda rol, ürün ve sürüm yazılıdır; oktaki numara Tablo 2'nin satırıdır. Mavi oklar akış hattını, turuncu oklar toplu hattı gösterir. Kesik ok (A katmanından MongoDB'ye) tasarımdır, kodlanmamıştır: A katmanının uyarısı bugün konsola yazılır. Kaynak kanit/mimari.svg, üreten betik `analiz/mimari_ciz.py`; sürümler çalışan kapsayıcılardan okundu.

**Tablo 2 — Garanti tablosu (Z0).** Satır numarası Şekil 1'deki ok numarasıdır. Denenmeyen hücreler "Denenmedi — beklenen" diye işaretlidir; beklenti ölçüm gibi sunulmaz. Denenen davranışların ayrıntısı Bölüm 11'dedir.

| # | Ok | ① Kaç kopya? | ② Sıra garantisi | ③ Ağ bölünürse |
|---|---|---|---|---|
| 1 | Olay kaynağı → toplama (`uretici.py` içinde) | yok (aynı süreç) | sensör başına üretim sırası | Kitte ağ yok. Gerçek sistemde sensör ya da ağ geçidi yerel tampon tutmalı; yoksa olay kaybolur |
| 2 | Toplama → Kafka | kitte 1 (RF=1); üretimde 3, `min.insync.replicas=2` | bölüm içinde `sensor_id` anahtarıyla sıralı, bölümler arası yok; idempotent üretici yeniden denemede sırayı korur, çift yazmaz | **Denendi** (60 s, Tablo 21 satır 1): üretici olayları bellekte tuttu, kayıp 0 (59.190 + 119 tekrar = 59.309 mesaj). `message.timeout.ms` (5 dk) aşılırsa olay kaybolur; denenmedi |
| 3 | Kafka → akış işleme (Spark) | 1 (tek düğüm, RF=1) | bölüm içi sıra; bölümler arası yok; sırasız olayı watermark tolere eder (A 30 s, B 12 dk) | **Denendi** (Tablo 21 satır 1 ve 7): Kafka 60 s içinde dönerse yığın gecikmeli tamamlanır, dönmezse iş düşer. Yeniden başlatınca checkpoint ofsetinden (`s3a://islenmis/_checkpoint/iot_dogruluk/`) devam eder: 41.401 ve 54.312 olayda eksik 0, fazla 0 |
| 4 | Akış (B katmanı) → S3/Delta | 1 (tek düğüm S3) | Delta commit sırası; her mikro yığın tek commit, checkpoint ofsetiyle eşleşir | Toplu yazmayla **denendi** (Tablo 21 satır 2): ≈83 s kesintide iş kendini toparladı, ≈111 s'de düştü; Delta her iki durumda tutarlı kaldı |
| 5 | Olay kaynağı → S3 ham (`uretici.py --toplu`) | 1 (tek düğüm S3) | gerekmez (gün başına dosya, toplu okunur) | **Denenmedi — beklenen:** yükleme hata verir; yarıda kalan üretim eksik veri bırakır (üretici önce eski nesneleri siler). Komut yeniden çalıştırılır; aynı grup kodu aynı veriyi üretir (idempotent) |
| 6 | S3 ham → toplu işleme (Spark) | 1 | yok (toplu iş) | Okuma aynı S3 istemcisinden geçer (deneyde hata yazmada görüldü). İş düşerse yeniden çalıştırılır: girdi değişmez, çıktı Delta'ya `overwrite` (idempotent) |
| 7 | Toplu işleme → servis deposu (MongoDB) | kitte 1 (tek `mongod`); üretimde 3 üyeli replika kümesi, yazma `w: "majority"` | gerekmez: doğal `_id` (`sensor-148\|2026-12-06T07`), aynı saat üzerine yazılır | **Denenmedi.** Bağlantı kopunca yükleme hata verir; yeniden çalıştırmak güvenlidir (Bölüm 9.1) |
| 8 | Servis deposu → sunum (pano) | 1 (`analiz/pano.html`) | her üretim tam anlık görüntü; dosya tek adımda değişir, yarım sayfa okunmaz | **Denenmedi — beklenen:** MongoDB'ye ulaşılamazsa `pano.py` hata ile durur, tarayıcı son panoyu göstermeye devam eder ("pano üretildi" saati eskir) |

**Tablo 3 — Kitin tek bilgisayar sadeleştirmeleri ve üretimde olması gereken** (kit [2], `README.md` §8)

| Kit | Üretimde |
|---|---|
| Kafka tek düğüm, RF=1: düğüm ölürse veri gider | 3 düğüm, RF=3, `min.insync.replicas=2` |
| S3 tek düğüm, çoğaltma yok | çoğaltmalı / silme kodlamalı nesne deposu |
| Spark `local[*]`: sürücü ve yürütücü aynı süreçte | kümede ayrı yürütücüler |
| Elasticsearch tek düğüm, replika 0 (şablon 3'te kullanılmıyor) | — |
| MongoDB tek `mongod` (replika kümesi yok) | 3 üyeli replika kümesi, `w: "majority"`; büyürse `{sensor_id: "hashed"}` ile shard (Bölüm 9.1) |
| Güvenlik kapalı (şifre/TLS yok) | kimlik doğrulama + TLS + ağ ayrımı |

Bileşen sürümleri Şekil 1'de ve Ek A'dadır (kanit: surumler.txt).

# 4. Ölçek ve eşik kararı (Z1)

Senaryo kartındaki hız ve saklama süresinden hacmi hesapladık ve tek makinenin yeterli olup olmadığına karar verdik. Hesaplar `analiz/z1_olcek.py` ile yapıldı (kanit: z1-olcek.txt); girdiler olcumler.csv ve senaryo.txt'tir. Sonuçlar hesaptır, ölçüm değildir.

**Tablo 4 — Hacim (1×, senaryo kartı)**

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

Diskte saklanan ham veri için S3'teki JSONL boyutunu kullandık (143,5 bayt/olay, satır sonu dahil, 3.000.000 olay); Kafka alım hızı için Kafka'daki mesaj boyutunu (142,5 bayt, 7.435 mesaj). İkisi %1'den az farklıdır.

**Tepe mi, ortalama mı?** Alım ve akış katmanını tepeye göre boyutlandırdık (8× = 480.000 olay/s, 68,40 MB/s): kartın 30 s uyarı sınırı tepe saatte de geçerlidir, kapasite ortalamaya göre kurulursa tepede kuyruk birikir ve uyarı 30 s'yi aşar. "Ortalamaya göre boyutla, tepeyi kuyrukta erit" alternatifi ucuzdur ama 30 s sınırını bozar; reddettik. Depolamayı ortalamaya göre boyutlandırdık: toplam hacmi günlük olay sayısı belirler ve kartta "en yoğun saatte 8×" günün yalnızca bir diliminden söz ettiği için günlük toplam ortalamaya yakın kalır (varsayım). Toplu veride en yoğun saat/ortalama 1,03'tür (kanit: a7-bolumleme.txt); zamansal tepe toplu veride yoktur, tepe üreticinin `--hiz` ayarıyla verilir.

**Tek makine mi, dağıtık mı?** Hacimleri H1 ders notunun tek-makine bantlarıyla (§7 [3]) karşılaştırdık; hız referansları §5 [3]'ten alındı: HDD 200, SATA SSD 550, NVMe 5.000 MB/s; 1 Gb/s ağ 125, 10 Gb/s ağ 1.250 MB/s.

**Tablo 5 — Hacim ve H1 §7 tek-makine bantları** (hesap)

| Veri | Hacim | H1 §7 bandı | Sonuç |
|---|---|---|---|
| Bir günlük ham JSON | 744,10 GB | 500 GB – birkaç TB: "tek sunucuda mümkün ama zorlanır" | tek gün bile bu bantta |
| 1095 gün Parquet zstd | 69,35 TB | birkaç TB üstü, sürekli büyüyen | dağıtık |
| 1095 gün ham JSON | 814,79 TB | birkaç TB üstü, sürekli büyüyen | dağıtık |

Okuma süresi (hacim ÷ hız; hesap Ek C): 69,35 TB'ın okunması NVMe ile ≈3,9 saat, HDD ile ≈4,0 gün, 1 Gb/s ağ ile ≈6,4 gün, 10 Gb/s ağ ile ≈15,4 saat sürer; ham 814,79 TB'ı bir NVMe ile okumak ≈1,9 gün alır. Veri tek NVMe'ye de sığmaz: hız sorunundan önce kapasite sorunu vardır. Alım hızında 1×'te 68,40 MB/s, 1 Gb/s bağın %54,7'sine ve HDD'nin %34'üne denk gelir; 10×'te 684 MB/s, 1 Gb/s ağı, HDD'yi ve SATA SSD'yi aşar ama 10 Gb/s ağa ve NVMe'ye sığar (684 < 1.250); 100×'te 6.840 MB/s hem NVMe'yi (5.000) hem 10 Gb/s ağı (1.250) aşar.

**Sonuç.** İlk tıkanan bileşen depolama kapasitesi ve saklama süresidir (1×'te bile; 63 TiB Parquet, yıllar boyu büyür). Tek düğümün yazma/ağ sınırı 10×'te (SATA SSD ve 1 Gb/s) ve 100×'te (NVMe) devreye girer. H1 ders notuna göre 1 GB CSV bellekte 3-5× yer tuttuğundan, bir günlük 744 GB'ın tek makine belleğinde işlenmesi de beklenmez. Karar: ham veri için dağıtık nesne deposu, alım için çok bölümlü Kafka kümesi; tek makine yalnızca ölçek küçültülmüş sınama içindir.

İşlem tarafında 480.000 olay/s için gereken yürütücü sayısı kitte ölçülemedi. Tepe yük deneyinde (Tablo 21 satır 4, kanit: kirilma-deneyi-tepe.txt) tek Spark işi denenen en yüksek giriş hızında (4.621 olay/s) bile yetişti: işlem hızı 9.489 olay/s, yığın süresi 14,6 s (tetik 30 s). Kitin "yetişemiyor" noktası bu hızın üstündedir; elimizde yalnızca bir alt sınır var: kartın ortalaması (60.000/s) bunun ≈13 katı, tepesi ≈104 katıdır. Yığın süresi 200'den 4.621 olay/s'ye 12–15 s arasında kaldı; süreyi satır sayısı değil yığın başına sabit iş (Delta commit, durum deposu) belirliyor, bu yüzden doğrusal yürütücü hesabı yapmadık.

**Tablo 6 — Verinin 10 ve 100 katı** (kanit: z1-olcek.txt)

| Büyüklük | 1× | 10× | 100× |
|---|---|---|---|
| Ortalama hız (olay/s) | 60.000 | 600.000 | 6.000.000 |
| Tepe hız (olay/s) | 480.000 | 4.800.000 | 48.000.000 |
| Kafka alım, tepe (MB/s) | 68,40 | 684,00 | 6.840,00 |
| Ham JSON, 1095 gün (TiB) | 741,05 | 7.410,50 | 74.105,03 |
| Parquet zstd, 1095 gün (TiB) | 63,08 | 630,78 | 6.307,78 |

Mimari değişim hesaptan çıkarılmış gerekçeli bir öneridir, ölçülmemiştir. 10×'te tek Kafka düğümü yerine çok düğümlü küme gerekir (bölüm sayısı hız ÷ bölüm başı kapasiteyle artar, Bölüm 6); ham veri çok düğümlü nesne deposunda durur, toplu işler kümede çalışır. 100×'te tepe alım ≈6,8 GB/s olur; bölgesel kümeler, uçta ön toplama (sensör ağ geçidinde dakikalık özet), doğrudan sütunlu biçim ve sıcak/soğuk katmanlı saklama düşünülür. Ön toplamayı ölçtük: toplu verimizde 1 dk'lık sensör özeti satırı yalnızca 1,42 kat, Parquet zstd boyutu 1,04 kat azalttı (Ek C). Bedel: olay başına 3σ anomali (T2) özetten hesaplanamaz, ham verinin kısa süreli kopyası gerekir.

# 5. Depolama: biçim, nesne deposu, tablo biçimi (Z2, Z4, Z7)

## 5.1 Dosya biçimi (Z2)

Ham JSON'dan Parquet'e geçişin boyut ve sorgu süresine etkisini ve kodek seçimini ölçtük. Veri 3.000.000 olay, 14 gün, 410,67 MiB JSON'dur; sorgu sensör başına ortalama sıcaklıktır. Süreler 3 turun ortancasıdır (kanit: a6-bicim.txt, olcumler.csv adım 6 Z2); makine Ek A'daki ana makinedir.

**Tablo 7 — JSON ve Parquet kodekleri**

| Biçim | Boyut (MiB) | JSON ÷ biçim (kat) | Yazma (s) | Sorgu (s) | JSON ÷ sorgu (kat) |
|---|---|---|---|---|---|
| JSON | 410,67 | 1 | — | 1,596 | 1 |
| Parquet snappy | 40,26 | 10,20 | 6,73 | 0,2965 | 5,38 |
| **Parquet zstd (seçilen)** | 34,96 | 11,75 | 6,38 | 0,2824 | 5,65 |
| Parquet gzip | 34,87 | 11,78 | 6,53 | 0,3335 | 4,79 |

Parquet + zstd'yi seçtik. gzip ile boyut farkı 0,09 MiB'dır (ihmal edilebilir), sorguda zstd en hızlıdır (0,28 s) ve yazması snappy'den yavaş değildir. snappy boyutta %15 daha büyüktür ve sorguda daha yavaştır. JSON'da şema çıkarımı 2,65 s, elle verilen şema 0,12 s sürdü (olcumler.csv "JSON şema çıkarımı / elle şema süresi"); bu yüzden şemayı elle verdik. Pushdown çalışmaktadır: kanit/explain-1.txt'te `ReadSchema` 7 sütundan 5'ini okur (projection pushdown) ve `PushedFilters: [IsNotNull(sensor_id)]` görünür (predicate pushdown); ayrıntı Bölüm 7'dedir.

## 5.2 Nesne deposu ve dosya düzeni (Z4)

Üç dosya düzenini kıyasladık: (a) bölümsüz, (b) `tarih=…/` iskelet çıktısı, (c) `tarih=…/` ve günlük birleştirme. Ölçüt, tek gün (2026-12-01) sorgusudur; 3 tur ortanca (kanit: a6-duzen.txt, olcumler.csv Z4).

**Tablo 8 — Dosya düzeni**

| Düzen | Dosya | Toplam (MiB) | Ort. dosya (MiB) | Listeleme (s) | Tek gün sorgusu: okunan dosya · MiB · süre (s) |
|---|---|---|---|---|---|
| (a) bölümsüz | 16 | 40,3 | 2,52 | 0,032 | 16 · 40,3 · 0,47 |
| (b) `tarih=…/` iskelet | 112 | 43,1 | 0,38 | 0,061 | 8 · 3,1 · 0,45 |
| **(c) `tarih=…/` + birleştirme (seçilen)** | **14** | 38,5 | 2,75 | 0,021 | **1 · 2,7 · 0,28** |

Tarih bölümlemesini seçtik, çünkü soruların çoğu zaman aralığına göre sorulur. (b) bölümlüdür ama 112 küçük dosya (ort. 0,38 MiB) bırakır. (c) gün başına 1 dosya yapar; tek gün sorgusu 8 yerine 1 dosya okur ve 0,45 s'den 0,28 s'ye iner. Birleştirme 8,89 s sürdü (`repartition(tarih)`). Bu veri boyunda listeleme süreleri milisaniye düzeyindedir; küçük dosyanın asıl bedeli ölçekle büyür: 1095 günde 128 MiB'lık dosyalarla ≈ 517 bin dosya olurken, akış işi her 10 s'de bölüm başına bir dosya yazsa ≈ 113,5 milyon dosya (≈ 220 kat fazla) oluşur (hesap Ek C). Bu yüzden düzen (c) seçildi; sürekli yazılan tablolarda düzenli birleştirme (Delta'da `OPTIMIZE`) gerekir.

**Nesne deposunun bedeli.** S3'te klasör yoktur, yalnızca anahtar önekleri vardır; "klasörü yeniden adlandırarak yayımla" işlemi atomik değildir (dosya dosya kopyalama ve silme). Spark'ın çıplak Parquet `overwrite`'ı önce eski dosyaları siler, yenilerini `_temporary/` altına yazıp iş sonunda taşır; yazma yarıda kesilirse eski 3.000.000 satır silinmiş, yenisi yayımlanmamıştır (Tablo 10). Çaresi tablo biçimidir (5.3).

## 5.3 Tablo biçimi (Z7)

Temiz tabloyu Delta olarak `s3a://tablolar/iot`'a yazdık (`tarih=…/`, gün başına 1 dosya, zstd; 2.992.700 olay; temizle + yaz 14,21 s, olcumler.csv Z5).

**İkinci yazma.** Toplu iş, bölgesi boş 1.187 olayı tabloda boş bırakıp yalnızca T1 sorgusunda dolduruyordu. `MERGE` ile bu olayları tabloda kalıcı olarak `sensorler.csv`'den düzelttik (`is/a10_delta.py`, kanit: a10-delta.txt). Satırlar 14 günün hepsine dağıldığı için `MERGE` 1.187 satır için 14 dosyanın 14'ünü de yeniden yazdı (11,5 s); Delta dosya içinde güncelleme yapmaz, dosyayı bütünüyle yeniden yazar.

**Tablo 9 — Delta sürümleri** (`DESCRIBE HISTORY` çıktısı, `s3a://tablolar/iot`)

| Sürüm | İşlem | Ne | Olay | Bölgesi boş |
|---|---|---|---|---|
| 0 | WRITE | iskeletin ilk çıktısı (tekrarlar dahil, 112 dosya) | 2.993.884 | — |
| 1 | WRITE | Adım 8 temiz tablo (14 dosya) | 2.992.700 | 1.187 |
| 2 | MERGE | bölge düzeltmesi (`numTargetRowsUpdated=1187`) | 2.992.700 | **0** |

Zaman yolculuğu çalışır: `versionAsOf=1` ve `timestampAsOf='2026-12-09 19:19:03'` ile eski sürüm okunduğunda 1.187 boş bölge hâlâ oradadır (örnek: `sensor-148`'in 2026-12-06 07:22:32 olayı sürüm 1'de `bolge=None`, sürüm 2'de `Ege`). Eski sürümlerin dosyaları silinmez: güncel sürüm 14 dosya okurken klasörde 140 dosya (111,7 MiB) vardır. `VACUUM` saklama süresinden eski dosyaları siler; zaman yolculuğu penceresi bir depolama maliyetidir ve 1095 günlük saklamada ayrıca karar verilmelidir.

**Atomik yazma deneyi** (`is/a10_kes.sh`, kanit: a10-kes-*.txt, olcumler.csv adım 10 Z7). Önce 3.000.000 ham olayı `surum=1` olarak yazdık, sonra aynı veriyi `surum=2` olarak `overwrite` ile üzerine yazarken işi kestik. Kesme iki türlü yapıldı: Ctrl+C (SIGINT, bütün süreç grubuna) ve `kill -9` (elektrik kesilmesi gibi, temizlik şansı yok). Kesme anı Spark UI'dan izlendi: 16 yazma görevinin 2–3'ü bitmişken (tam yazma 13–18 s).

**Tablo 10 — Yarıda kesilen yazma: Delta ve çıplak Parquet**

| | Delta | Çıplak Parquet |
|---|---|---|
| Ctrl+C sonrası okunan | **3.000.000 satır, hepsi `surum=1`** | **okunamıyor** (`UNABLE_TO_INFER_SCHEMA`) |
| `kill -9` sonrası okunan | **3.000.000 satır, hepsi `surum=1`** | **okunamıyor** |
| Klasörde kalan | kesilen yazmanın 2 (Ctrl+C) / 16 (`kill -9`, 40,3 MiB) dosyası; Delta günlüğünde yok, okuyucu görmez | görünür Parquet 0; `_temporary/` altında 11 / 16 yarım dosya |
| Geçmiş | yalnızca v0; yarım yazma sürüm oluşturmadı | — |

Delta'da bir yazma, `_delta_log/`'a bir JSON dosyasının yazılmasıyla görünür olur; tek nesnenin yazılması atomiktir. Veri dosyaları önce, günlük kaydı en son yazılır; kesilen yazmanın dosyaları günlükte olmadıkları için okunmaz. `kill -9` deneyinde 16 dosyanın hepsi tamamlanmıştı (20:37:11–13), sinyal ise commit'ten önce geldi (20:37:13,6); yani "veri yazıldı ama tabloya girmedi" durumu da görüldü. Yetim dosyaları `VACUUM` temizler.

**Tablo biçimi olmasaydı hangi hatayı yaşardık?** Gece çalışan toplu iş, temiz tabloyu `overwrite` ederken kesilirse (bellek hatası, makine kapanması, S3 kesintisi) dünkü tablo da yok olurdu. Servis ve panolar boş ya da okunamaz bir klasör görür, 1095 günlük geçmiş yeniden hesaplanmak zorunda kalırdı. Delta'da aynı kesinti okuyucuya hiç yansımaz; son başarılı sürüm okunmaya devam eder. Ayrıca yanlış bir düzeltmeyi (`MERGE`) `versionAsOf` / `RESTORE` ile geri alabiliriz.

# 6. Bölümleme, çoğaltma, tutarlılık (Z3)

## 6.1 Anahtar seçimi ve sıcak nokta

Aday anahtarlar 2.993.884 olay üzerinde ölçüldü (kanit: a7-bolumleme.txt).

**Tablo 11 — Anahtar adayları**

| Aday | Anahtar sayısı | En büyük anahtar payı | En büyük/medyan | Sıcak nokta? |
|---|---|---|---|---|
| `sensor_id` | 201 (200 + boş) | %0,52 (`sensor-066`) | 1,02 | yok |
| `bolge` | 8 (7 + boş) | %14,48 (Akdeniz) | 1,02 | yok; ama anahtar sayısı çok az |
| zaman | — | en yoğun saat/ortalama 1,03 | — | yok |

**Tablo 12 — En yüklü bölüm ÷ ortalama** (kanit: a7-bolumleme.txt, olcumler.csv Z3)

| Anahtar → bölüm işlevi | 3 bölüm | 6 bölüm | 12 bölüm |
|---|---|---|---|
| `sensor_id`, Spark hash (murmur3) | 1,11 | 1,16 | 1,38 |
| **`sensor_id`, Kafka crc32 (üreticinin gerçekte kullandığı)** | **1,09** | **1,22** | **1,35** |
| `sensor_id`, Kafka murmur2 (Java istemcisi) | 1,05 | 1,36 | 1,44 |
| `bolge`, Spark hash | 1,30 | 2,60 (5/6 dolu) | 3,47 (7/12 dolu) |

Anahtar olarak `sensor_id`'yi seçtik: hacim dengelidir (en büyük/medyan 1,02) ve aynı sensörün olayları aynı bölümde sıralı kalır (son görülme ve tekrar ayıklama için gerekir). `bolge`'yi reddettik: yalnızca 7 değeri vardır, 6 bölümde 5'i, 12 bölümde 7'si dolar ve en yüklü/ortalama 2,60 ile 3,47'dir. `sensor_id`'de dengesizlik bölüm sayısıyla artar (crc32 ile 1,09 → 1,35); sebep sıcak anahtar değil, 200 anahtarın azlığıdır (karma çarpışmaları). Sıcak nokta çözümü (tuzlama vb.) uygulanmadı: en büyük anahtar %0,52'dir, gerek yoktur; bu yüzden önce/sonra ölçümü de yoktur. Çarpıklık hacimde değil anomalidedir (Bölüm 10).

## 6.2 Bölüm sayısı

Bir bölümün kaldırdığı yazma hızını ölçtük (`is/a11_kafka_perf.py`, kanit: a11-kafka-perf.txt, olcumler.csv adım 11 Z3). Araç `kafka-producer-perf-test`; 2.000.000 kayıt × 143 bayt, `acks=all`, 1 ısınma + 3 tur, sıra dönüşümlü, ortanca.

**Tablo 13 — Kafka yazma hızı, ana makine (tek aracı, tek disk)**

| Konu | MB/s | kayıt/s | p99 gecikme (ms) |
|---|---|---|---|
| 1 bölüm (`perf-1`) | 91,40 | 670.241 | 305 |
| 12 bölüm (`perf-12`) | 134,89 | 989.120 | 5 |

Kartın tepesi 480.000 olay/s × 142,5 bayt = 68,4 MB/s'dir. Formül (`analiz/adim11-komutlar.md` §1) şudur: bölüm ≥ 68,4 ÷ (91,40 × 0,7) = 1,07, yani **en az 2**. Anahtar dengesizliğiyle büyütüldüğünde (Tablo 12) 3 bölümde 1,17, 6'da 1,30, 12'de 1,44 bölümlük hız gerekir; üçü de yeter. 12 bölüm hızı 12 kat değil yalnızca 1,48 kat artırdı: bu makinede darboğaz bölüm değil, tek disk ve tek aracıdır. Tek bölümde p99 gecikme 305 ms, 12 bölümde 5 ms'dir; tek bölüm doyuyor, iş parçacıkları tek kuyrukta bekliyor.

Ölçüm tek makinedir; üç aracılı, RF=3'lü kümede `acks=all` kopyaları da bekler ve bölüm başına hız düşer, bu yüzden "en az 2" bir alt sınırdır. Önerimiz N = 6: tepe yükte 2 bölümün üstünde pay bırakır, dengesizlik 1,22 ile 3'e yakın kalır (12'de 1,35) ve tüketici tarafında 6 Spark görevine kadar paralellik verir.

## 6.3 Tekrar (idempotentlik)

Toplu tarafta 6.116 satır bütün alanları aynı tekrardı; `dropDuplicates` ile attık (3.000.000 → 2.993.884; olcumler.csv adım 8; sayı üreticinin bildirdiğiyle aynıdır). Atılmasaydı sayımlar şişerdi (T1 `olay` sütunu). Akışta üretici 7.417 olay gönderdi, Kafka'da 7.435 mesaj var; fark +18'dir (%0,24), çünkü üretici tekrarları "gönderilen"e saymaz (kanit: akis-a-ilk-deneme.txt).

Tekrarı `sensor_id + olay_zamani` ile değil **bütün alanlarla** tanımladık, çünkü IoT olayında kimlik alanı yoktur. Dayanak `is/a6_kirli.py` çıktısıdır (kanit: a6-kirli.txt; ikinci makinedeki kopya a6-kirli-furkan.txt, sayılar birebir aynı): (a) ham 3.000.000 satırda bütün alanları aynı fazla kopya 6.116'dır (%0,204); (b) `sensor_id + olay_zamani` aynı ama değerleri farklı 15 anahtar / 30 satır vardır. Anahtar bazlı ayıklama bu 15 çiftte gerçek (farklı değerli) ölçümlerden birini atardı; bütün alanlara göre `dropDuplicates` atmaz.

## 6.4 Çoğaltma ve tutarlılık

**Çoğaltma düzeni.** Kitte Kafka RF=1 ve S3 tek kopyadır. Üretimde Kafka RF=3 + `min.insync.replicas=2` olmalı, nesne deposu çoğaltmalı olmalıdır.

**C mi A mı, PACELC.** Veri yolu (üretici → Kafka → B katmanı → Delta) **PC/EC**'dir; bölünmede tutarlılığı seçtik. `acks=all` + idempotent üretici yeterli kopya onaylamadan yazıyı kabul etmez (üretimde `min.insync.replicas=2`; yoksa yazı reddedilir ve bölüm kullanılamaz olur); akış işi Kafka'ya ulaşamayınca yığını bekler ya da düşer, eksik veriyle sonuç yazmaz. Kafka durdurma deneyi bunu gösterdi (Tablo 21 satır 1): 60 s'lik kesintide sistem kullanılamaz oldu, ama olay kaybolmadı ve sayım tutarlı kaldı (41.401 olayda eksik 0, fazla 0).

Bölünme yokken de gecikme yerine tutarlılığı seçtik (`acks=all` kopyaları bekler, Tablo 13'teki hız tek makine üst sınırıdır; B katmanı 12 dk watermark'la geç veriyi bekler). Bilinçli istisna A katmanıdır: orada **EL** seçtik, 30 s'den geç olay sayıma girmez (Tablo 16), karşılığında uyarı 30 s'de çıkar. Kartın "hiçbir olay kaybolmamalı" koşulu C'yi, "30 s içinde uyarı" koşulu A katmanındaki L'yi zorunlu kılar; iki katman bu yüzden vardır.

**Karar: N = 6**; konu 6 bölümle açıldı ve bütün Adım 11 koşuları bununla yapıldı.

# 7. Toplu hat (Z5)

Toplu iş (`is/toplu_is.py`) şu zinciri çalıştırır: ham JSON (3.000.000) → temizleme → `sensorler.csv` ile join (200 satır) → toplulaştırma (T1, T2) → Delta. Temiz olay sayısı 2.992.700'dür. Temizle ve Delta'ya yaz 14,21 s, T1 ilk sorgu 1,57 s, T2 ilk sorgu 2,81 s sürdü (olcumler.csv Z5).

## 7.1 Shuffle yapısı ve `explain` yorumu

Planlar kanit/explain-1.txt ve explain-2.txt'tedir, tam yorum explain-yorum.md'dedir (`shuffle.partitions=8`, AQE açık).

**T1 (bölge × saat).** Scan, `ReadSchema` ile 7 sütundan 5'ini okur (`nem` ve `tarih` okunmaz). `sensorler.csv` 6,3 KiB olduğundan ve 10 MB eşiğinin çok altında kaldığından Spark kendisi **BroadcastExchange** seçti. Shuffle `groupBy(bolge, saat)` yüzünden kaçınılmazdır: aynı bölge-saatin satırları farklı görevlerde bulunur. Ön toplama sayesinde ağdan ara sayılar geçer.

**T2 (sensör anomali).** Tablo iki kez okunur (sensör istatistiği ve olayları işaretleme) ve plan 3 shuffle içerir: (1) istatistik için `groupBy(sensor_id)`, (2) ilk planda **SortMergeJoin** için iki tarafın `sensor_id`'ye göre karıştırılması (en pahalısı; Spark istatistik tablosunun küçüklüğünü bilmiyor), (3) `orderBy` için range partition (200 satır, önemsiz). AQE sonradan BroadcastHashJoin'e çevirdi, ama büyük taraf shuffle'ı o sırada zaten yapılmıştı.

**Aşağı itilen filtre:** `PushedFilters: [IsNotNull(sensor_id)]` (boş anahtar zaten eşleşemez).

## 7.2 Spark UI

Spark UI ekran görüntüleri Şekil 2 ve 3'tedir. T1 SQL planında (kanit: spark-ui-t1-sql.png) Parquet taraması 14 dosya, 30,2 MiB, 2.992.700 satırdır.

![Spark UI, Jobs/Stages: tamamlanan ve atlanan aşamalar](../kanit/spark-ui-asamalar.png)

**Şekil 2 — Spark UI, aşamalar.** Toplu iş ve T1/T2 sorgularının aşamaları: 50 tamamlanmış, 40 atlanmış (önceki işin shuffle çıktısı yeniden kullanıldığı için atlanan aşamalar yeniden hesaplanmaz). Shuffle okuma/yazma sütunları Exchange düğümlerinin karşılığıdır.

![Spark UI, 3. aşamanın görev süresi dağılımı](../kanit/spark-ui-asama3-gorev-dagilimi.png)

**Şekil 3 — Spark UI, 3. aşamanın görev süresi dağılımı** (`dropDuplicates` için ham JSON okuma ve shuffle'a yazma; 16 görev, giriş 411,5 MiB / 3.000.000 kayıt, shuffle yazma 94,7 MiB). Görev süresinin ortancası da en büyüğü de 4 s'dir; giriş görev başına 29,2 MiB ile eşittir (en kısa görev 1 s, yalnızca 1,2 MiB'lık son parçayı okuyor). Çarpıklık olmadığından çarpıklık çözümü (tuzlama vb.) gerekmedi.

## 7.3 Performans kararı: `broadcast(istat)` (T2)

T2'de istatistik tablosunu `broadcast` ile dağıttık. Aynı veriyle 3 tur + ısınma çalıştırdık, ortancayı aldık (kanit: a8-performans.txt, olcumler.csv Z5).

**Tablo 14 — T2 `broadcast` önce/sonra**

| | Önce (SortMergeJoin) | Sonra (`broadcast(istat)`) |
|---|---|---|
| Shuffle'a yazılan veri | 39,41 MiB | 0,24 MiB |
| Süre (ortanca) | 1,35 s | 0,92 s (%32 kısalma) |

Üç ayrı koşuda süre kazancı %9–32 oynadı (1,27→1,00; 1,27→1,16; 1,35→0,92 s): bu veri boyunda süre oynaktır, tutarlı kanıt shuffle verisindeki düşüştür. Sonuçlar iki sürümde birebir aynıdır. Gerekçe: broadcast edilen tablo sensör sayısıyla (200) sabittir, shuffle edilen veri olay sayısıyla büyür; gerçek ölçekte kazancın artması beklenir (ölçülmedi). Alternatif `spark.sql.shuffle.partitions` ayarı (kitte zaten 200 → 8) shuffle'ı küçültür ama kaldırmaz; reddettik.

# 8. Akış hattı (Z8)

## 8.1 Konu tasarımı ve üretici ayarları

Konu `sensorler`, anahtar `sensor_id`'dir. Bölüm sayısı hesabı Bölüm 6.2'dedir: formülle en az 2, önerilen ve akış koşularında kullanılan N = 6 (tepe yükte pay bırakır, en yüklü bölüm oranı 1,22; 12 bölüm tek düğümde hızı yalnızca 1,48 kat artırdığı için daha fazlası kazandırmaz, Tablo 12, 13). Sıralama garantisi yalnızca bölüm içindedir (aynı sensör sıralı); bölümler arası ve konu genelinde yoktur.

Üretici kit varsayılanıyla `acks=all` + idempotent çalışır. `acks=all`, bütün eşzamanlı kopyalar yazımı onaylayana kadar bekler; idempotent üretici, Kafka içindeki yeniden denemelerde aynı mesajı iki kez yazmaz. Kart "hiçbir olay kaybolmamalı" dediği için bu doğru seçimdir; bedeli gecikmedir. Kitte RF=1 olduğundan `acks=all` fiilen yalnızca lideri bekler (fark RF=3'te çıkar); `--acks 1` ile fark ölçülmedi. Üreticinin bilerek iki kez gönderdiği olaylar (%0,2) uygulama düzeyinde tekrardır; idempotent üretici bunları ayıklamaz, B katmanı ayıklar.

## 8.2 İki katmanlı tasarım

Kartın 30 s uyarısı ile sıfır kayıp ve %15 olayın 10 dk geç gelmesi çelişir. Tek watermark ikisini birden sağlayamaz: `append` modunda pencere sonucu watermark kadar gecikir, yani 10 dk'lık watermark'la uyarı 30 s'de çıkamaz. Çözümümüz iki katmandır (`is/akis_hatti.py`):

- **A katmanı (uyarı):** pencere 1 dk, watermark 30 s, `update` modu (pencere kapanmadan sonuç), tetik 10 s. Ödün: 30 s'den geç gelen olay A'nın sayımına girmez; kayıp sınırından burada ödün veriyoruz. İlk gözlemde 19:07–19:08 penceresi, pencere kapanmadan 19:07:20'de yazıldı (kanit: akis-a-ilk-deneme.txt, saatler UTC); 13 yığın çalıştı, hata yok. Bu bir gözlemdir, ölçüm değildir: `update` modundaki uyarı gecikmesi ayrıca ölçülmedi (Tablo 16'daki 90 s, `append` modundaki pencere-sonu yazım gecikmesidir).
- **B katmanı (doğruluk):** watermark 12 dk (10 dk geç + pay), tekrar ayıklama, `append` → Delta. Geç veri sayıma girer, sonuç ~12 dk gecikir. Ödün: 30 s uyarı için kullanılamaz; kayıp sınırı bununla karşılanır.

Watermark değerlerini Tablo 16 ve Tablo 21 satır 3'teki deneylerle sınadık. Pencereyi 1 dk sabit (tumbling) seçtik: A1 eşikleri 1 dk pencerenin en büyük değerine göre belirlendi (8.3). Kayan pencere aynı olayı birden çok pencerede tutup durumu katlar; oturum penceresi, sensör sürekli ölçtüğü için anlamsızdır. Karttaki "son 10 dk" sorusu, okuma anında son 10 pencerenin birleştirilmesiyle yanıtlanır; kodda 10 dk'lık ayrı pencere yoktur, tetik 10 s'dir.

## 8.3 A1 eşiklerinin seçimi

Eşikleri veriden seçtik (`analiz/a1_esik.py`, kanit: a1-esik.txt; ölçüm). Kodla aynı biçimde 1 dk sensör penceresinin en büyük değerine genel eşik uyguladık; doğruluğu T2'nin 3σ anomali pencerelerine göre ölçtük. Kural: sensör-gün başına ≤ 1 yanlış uyarı, sonra en yüksek duyarlılık. Çalıştırma: `--esik-sicaklik 34.5 --esik-titresim 0.5`.

**Tablo 15 — A1 eşikleri**

| Ölçüm | Eşik | Kesinlik | Duyarlılık | Not |
|---|---|---|---|---|
| Titreşim | > 0,5 | 1,000 | 1,000 | 11.454 anomali penceresinin hepsi, yanlış uyarı yok; 818,5 uyarı/gün |
| Sıcaklık | > 34,5 °C | 0,805 | 0,917 | uyarıların %32'si Güneydoğu'dan (eşit pay ≈ %14; orada kesinlik 0,405) |
| Nem | verilmedi | — | 0,075 | veride nem anomalisi yok; kuralın seçtiği 71'in uyarılarının %100'ü Doğu Anadolu'dan |

Sıcaklıktaki sapmanın nedeni bölge ortalamalarının 11,3–29,0 °C arasında olmasıdır. Bölge başına eşik bu sapmayı giderir (ör. Doğu Anadolu 19,5 °C, Güneydoğu 36,5 °C); kod tek genel eşik aldığı için sıcaklık ikincil uyarıdır, birincil uyarı titreşimdir.

## 8.4 Watermark deneyi

Kart oranını (%15) ve `--gec-orani 0.3` koşusunu 25'er dk çalıştırdık (komutlar `analiz/adim11-komutlar.md` §2; kanit: a11-kart-15.txt, a11-gec-30.txt; ana makine, konu 6 bölüm). %50 koşusu Tablo 21 satır 3'tedir.

**Tablo 16 — Watermark deneyi**

| Koşu | Gönderilen | Kafka'daki mesaj | wm12 sayıma girmeyen (%) | wm30 sayıma girmeyen (%) |
|---|---|---|---|---|
| kart-15 | 147.892 | 148.189 (+297 tekrar, 66 kirli) | 0 / 79.643 (%0,00) | 19.720 / 141.224 (%13,96); yalnız koşu içindeki pencerelerde 15.171 / 132.393 (%11,46) |
| gec-30 | 147.951 | 148.257 (+306 tekrar, 64 kirli) | 0 / 82.080 (%0,00) | 39.605 / 144.932 (%27,33); yalnız koşu içindeki pencerelerde 31.134 / 133.534 (%23,32) |

12 dk'lık watermark iki koşuda da hiçbir olayı kaçırmadı. 30 s'lik watermark'ın kaçırdığı pay geç veri oranıyla birlikte büyüdü (tüm kapanmış pencerelerde %13,96 → %27,33 → %46,11; Tablo 21 satır 3). Kaçan pay geç oranın biraz altında kalır, çünkü geç olayların bir kısmı 30 s'den az gecikiyor ya da penceresi henüz kapanmamışken geliyor. Bedel gecikmededir: yazım gecikmesi ortancası wm12'de 780 s, wm30'da 90 s'dir (iki koşuda da aynı; kanit: a11-*.txt). Ölçüm notları Ek C'dedir.

## 8.5 Yeniden başlatma deneyi ve teslim garantisi

B katmanı (`--watermark-b "3 minutes"`; pencereler kısa sürede kapansın diye, teslim garantisi watermark'tan bağımsızdır) çalışırken üretici 12 dk (`--gec-en-fazla-dk 2`) olay gönderdi. 5. dakikada iş `pkill -9 -f SparkSubmit` ile öldürüldü, 1,5 dk sonra aynı komutla yeniden başlatıldı (`adim11-komutlar.md` §4).

Gönderilen 71.116, Kafka'da 71.238 oldu (+122 tekrar, 30 kirli). Kapanmış 12 pencerede olması gereken 54.312 olayın **54.312'si sayıldı: eksik 0, fazla 0, aynı pencere iki kez yazılmış 0** (kanit: a11-yeniden-baslatma.txt). Delta geçmişi 0–25 kesintisizdir ve her sürüm bir kez görünür (kanit: a11-yeniden-baslatma-tarihce.txt). Yeniden başlayan ilk yığın checkpoint'teki ofsetten devam edip öldürme sırasında Kafka'da biriken 10.062 olayı işledi.

**Teslim garantisi:** B katmanında **tam bir kez (etkin olarak)**. Checkpoint hangi ofsete kadar işlendiğini tutar, Delta her yığını tek commit olarak yazar, tekrar ayıklama da üreticinin çift gönderdiği olayları atar; deney üçünün birlikte kayıp ve çift sayım üretmediğini gösterdi. Üreticiden Kafka'ya `acks=all` + idempotent üretici kullanılır (8.1).

Sınırlar: çöküş iki yığının arasına düştü (yığın 10 commit edildikten 16 s sonra); yazma ortasında çöküş akışta denenmedi (Delta'nın yarıda kesilen yazması toplu tarafta Tablo 10'da denendi); deney tek koşudur. A katmanının checkpoint'i yoktur (Spark geçici `/tmp` kullanır), bu yüzden deney B katmanında yapıldı.

"Son 10 dk": kodda 1 dk pencere ve 10 s tetik var, 10 dk'lık ayrı pencere yok; soru okuma anında son 10 pencerenin birleştirilmesiyle yanıtlanır.

# 9. Servis deposu ve arama / pano (Z6, Z9)

## 9.1 Servis deposu (Z6)

Servis deposu olarak kitte hazır **MongoDB 7.0**'ı (`--profile servis`) seçtik. Toplu sonuçları Spark ile Delta tablosundan hazırladık (`is/servis_hazirla.py`, 14,96 s), `araclar` kapsayıcısından MongoDB'ye yükledik ve her erişim desenini ölçtük (`is/servis_yukle.py`, kanit: servis-mongo.txt, olcumler.csv adım 9 Z6). İstemci Docker ağının içindedir (uygulama sunucusunun duracağı yer); süre sürücü, ağ ve MongoDB gidiş-dönüşünü kapsar. Her desen 200 ısınma + 3 tur × 2.000 çağrıdır (dizinsiz desende tur başına 200), her çağrıda rastgele sensör/saat/bölge seçilir; p99, üç turun p99 değerlerinin ortancasıdır. Senaryo kartındaki sınır **p99 ≤ 50 ms**'dir.

**Tablo 17 — Erişim desenleri ve ölçülen gecikme**

| Kod | Sorgu (kim okur) | Kaynak soru | Sıklık (varsayım) | Koleksiyon, dizin | p50 (ms) | p99 (ms) |
|---|---|---|---|---|---|---|
| S1 | Sensör kartı: boyut + anomali oranı + son görülme (operatör ekranı) | T2, A2 | her açılışta; pano 10 s'de bir yeniler | `sensorler`, `_id` | 0,22 | 0,36 |
| S2 | Bir sensörün son 24 saati, saatlik (grafik) | T1/T2 ayrıntı | kart açılınca | `sensor_saat`, `{sensor_id, saat}` | 0,37 | 0,53 |
| S3 | Bölgenin günlük deseni, 24 saat | T1 | günde birkaç kez | `bolge_saat`, `{bolge, saat}` | 0,29 | 0,46 |
| S4 | En çok anomali veren 10 sensör | T2 | pano yenilemesinde | `sensorler`, `{anomali.oran: -1}` | 0,26 | 0,41 |
| S5 | Susan sensörler (son görülme 15 dk'dan eski) | A2 | pano yenilemesinde | `sensorler`, `{son.zaman}` | 0,23 | 0,37 |

Bütün desenler sınırın çok altındadır; en kötü p99 0,65 ms'dir (S2'nin kova biçimi, Tablo 18). Sıklık sütunu varsayımdır (kartta yok), gecikme ölçülmüştür. S5 bu veride 0 sensör döndürdü (veri sonundan önceki 15 dk'da susan sensör yok).

**Neden MongoDB?** Sorguların hepsi anahtarla (sensör, bölge) ya da küçük bir dizinli sıralamayla cevaplanır; join ya da serbest metin araması yoktur. Belge modeli sensör kartını tek okumada verir (S1), şema esnektir ve kitte hazırdır. Alternatifler: Redis daha hızlı olurdu ama S2/S4/S5 gibi aralık ve sıralama sorguları için yapıları elle kurmak gerekir ve veri bellekte durur. PostgreSQL bu desenleri de karşılar ama join'e ihtiyacımız yoktur ve kitte yoktur. Elasticsearch arama içindir, bizde metin araması yoktur. Cassandra çok yüksek yazma hızında güçlüdür ama tek sorgu deseni için tablo tasarımı ister ve kitte yoktur.

**Veri modeli (gömme ve referans).**

- `sensorler`: sensör başına 1 belge, `_id = sensor_id`. Boyut bilgisi, anomali özeti (`anomali: {olay, sayi, oran}`) ve son ölçüm (`son: {zaman, sicaklik, titresim}`) **gömülüdür**: hep birlikte okunur, belge küçüktür ve büyümez (ort. 190 bayt).
- `sensor_saat`: sensör × saat başına 1 belge, sensöre `sensor_id` ile **referanslıdır**. `_id` doğal anahtardır (`sensor-148|2026-12-06T07`); aynı saat yeniden yazılırsa üzerine yazılır, yani yükleme yeniden çalıştırılabilir (idempotent).
- `bolge_saat`: T1'in 168 satırı, `_id = bolge|saat`.

**Tablo 18 — "Sensörün son 24 saati" (S2) için iki model ve dizin**

| Model | Belge | Ort. belge (bayt) | Veri (MiB) | p99 (ms) | İncelenen belge (24 dönen için) |
|---|---|---|---|---|---|
| **(A) saat başına belge, `{sensor_id, saat}` dizini (seçilen)** | 67.200 | 184 | 11,79 | 0,53 | 24 (IXSCAN) |
| (B) sensör-gün kovası: 24 saat bir belgede gömülü | 2.800 | 3.151 | 8,41 | 0,65 | — |
| (A), dizinsiz (tam tarama) | 67.200 | 184 | 11,79 | 22,77 | 67.200 (COLLSCAN) |

(A) ve (B) gecikmede aynı düzeydedir. (B) %29 daha az yer tutar ve dizinde 24 kat daha az anahtar vardır. Yine de (A)'yı seçtik, çünkü aynı sonuç yeniden yazılabilir (iş yeniden başlatılınca ya da ağ hatasından sonra yazım tekrarlanınca; tekrar bu hatta gerçektir: Kafka'da 7.417 gönderilen olaya karşı 7.435 mesaj ölçüldü, Bölüm 6.3). (A)'da tekrar eden yazım aynı `_id`'nin üzerine yazar; (B)'de saat bir diziye `$push` ile eklenir, aynı saat diziye iki kez girer ve belge gün boyunca büyür.

Dizin şarttır: dizinsiz aynı sorgu 24 belge için 67.200 belgeyi tarar (p99 22,77 ms; bu veride hâlâ sınırın içindedir). Tarama süresi belge sayısıyla doğrusal büyür: 1095 günde belge sayısı 1095 ÷ 14 ≈ 78 kat olur ve tarama yaklaşık 78 × 22,77 ≈ 1,8 s sürerdi (hesap, ölçülmedi). Dizinli sorgu yalnızca dönen 24 belgeyi okur.

**Shard anahtarı ve monoton anahtar riski.** Kitte tek düğüm vardır, sharding yoktur; aşağıdaki, 4 shard varsayımıyla yapılmış hesaptır (kanit: servis-mongo.txt). `sensor_saat` büyüyen koleksiyondur. `{saat: 1}` anahtarı monoton artar: aralık bölümlemede yeni saat hep en büyük aralığa düşer, son saatin 200 yazımının **%100'ü** tek shard'a gider, diğer üçü boşta kalır (sıcak shard). `{sensor_id: "hashed"}` ile aynı 200 yazım shard başına 48 / 52 / 41 / 59 dağılır (en yüklü ÷ ortalama 1,18). Seçimimiz **`{sensor_id: "hashed"}`** olurdu; S2 her zaman `sensor_id` içerdiği için tek shard'a gider. Bedeli, S4/S5 gibi bütün sensörleri tarayan sorguların bütün shard'lara sorulmasıdır; ama onlar 200 belgelik `sensorler` koleksiyonundadır, bu koleksiyon küçüktür ve sharding gerektirmez. Bu soru Kafka'daki anahtar seçimiyle aynıdır: orada da anahtar `sensor_id`'dir (Bölüm 6).

**Sınırlar.** Ölçüm tek istemci ve tek iş parçacığıdır; eşzamanlı yük yoktur, gerçek pano yükünde p99 artar. Veri belleğe sığar (toplam ≈20 MiB), disk okuması ölçülmedi. Servis deposu şimdilik toplu sonuçlarla doludur: akış hattının `sensorler.son` alanına `upsert` etmesi tasarımdır, kodlanmadı.

## 9.2 Pano (Z9)

Şablon 3 için yönerge Kibana, Grafana ya da Python/R ile güncellenen grafiklerden birini istiyor. **Python ile üretilen HTML pano**yu seçtik (`is/pano.py` → `analiz/pano.html`, ekran görüntüsü kanit: pano-1.png).

![Sensör izleme panosu](../kanit/pano-1.png)

**Şekil 4 — Sensör izleme panosu** (`analiz/pano.html`, 10.12.2026 02.00'de üretildi). Üstte dört gösterge: sensör sayısı, genel anomali oranı (%0,40), susan sensör sayısı (0) ve en yüksek anomali oranı (`sensor-069`, %2,51). Altta en çok anomali veren 10 sensör (T2), bölge × Türkiye saati ortalama sıcaklık ısı haritası (T1) ve en yüksek oranlı sensörün son 24 saati; kırmızı nokta o saatte en az bir anomali olduğunu gösterir.

**Ne gösteriyor?** İki toplu sorunun (T1, T2) cevabını ve A2'nin servis tarafını ("hangi sensör sustu?"). Grafiklerin üzerine gelince değerler görünür; çubuk grafiğin altında tablo görünümü vardır.

**Verisini nereden alıyor?** Doğrudan MongoDB'den (Bölüm 9.1); her üretimde S2–S5 sorgularıyla okunur, ayrı bir veri kopyası yoktur.

**Ne sıklıkla güncelleniyor?** Betik `--aralik 10 --tur 0` ile 10 s'de bir yeniden üretir, sayfa da kendini 10 s'de bir yeniler; bu aralık akış işinin tetik aralığıyla aynıdır (Bölüm 8). Bir üretim (MongoDB sorguları + HTML) 3 üretimin ortancasıyla 11,82 ms sürer (olcumler.csv adım 12 Z9), yani aralığın yüzde birinden azdır (binde ≈1,2). Dosya önce geçici adla yazılıp tek adımda değiştirilir; tarayıcı yarım sayfa görmez. Veri bugün yalnızca toplu yüklemeyle değiştiği için pano yeni yüklemeden sonra değişir; akış katmanı `sensorler.son`'a yazınca (Bölüm 9.1, sınırlar) "susan sensör" göstergesi 10 s gecikmeyle canlı olur.

**Alternatifler.** Kibana yalnızca Elasticsearch'teki veriyi gösterir; sonuçları ayrıca oraya yazmak ikinci bir kopya ve senkron sorunu demektir, üstelik Docker'a daha çok bellek ister (5 GB yerine 7 GB; yönerge [1] Bölüm 12). Arama sorgumuz olmadığı için reddettik. Grafana kitte yoktur, ayrı kapsayıcı gerektirirdi. Python panosu mevcut `araclar` kapsayıcısında çalışır.

# 10. Veri kalitesi ve bulgular: KVKK notu, kirli veri, grafikler (Z10)

## 10.1 KVKK notu

Veri sözlüğündeki (Ek B) alanların hiçbiri gerçek kişiyi doğrudan tanımlamaz. `sensor_id` bir cihaz kimliğidir (`sensor-001`…`sensor-200`), `bolge` yedi coğrafi bölgeden biridir (il, ilçe ya da adres değil), ölçümler fiziksel büyüklüktür. IP adresi, ad, e-posta, koordinat ya da kullanıcı kimliği yoktur; dolayısıyla **bu veri kümesinde kişisel veri bulunmuyor**.

Koşullu risk: sensör bir kişiye ya da konuta (ör. akıllı ev) bağlanırsa `sensor_id` + zaman damgası + ölçümler yaşam örüntüsü çıkarır ve kişisel veri sayılabilir. O durumda (1) `sensor_id` anahtarlı karma (HMAC) ile takma adlandırılır ve eşleme tablosu ayrı, erişim kontrollü tutulur; (2) `bolge` il/ilçeye indirgenmez, bölge düzeyinde bırakılır; (3) 1095 günlük ham saklamanın amaca uygunluğu gözden geçirilir (veri minimizasyonu).

Maskeleme uygulamadık, çünkü kişisel alan yoktur; `sensorler.csv` yalnızca bölge, model ve kurulum yılı içerir. Hüküm gerçek mesajlarla doğrulandı: `kafka-console-consumer` ile alınan 20 mesajda (kanit: adim3-ornek-olaylar.txt; anahtar = `sensor_id`) ad, e-posta, IP, koordinat ya da kullanıcı kimliği yoktur; yalnızca `olay_zamani`, `sensor_id`, `bolge`, `sicaklik`, `nem`, `titresim` alanları vardır. Örnek mesaj: `sensor-108	{"olay_zamani": "2026-12-09T20:46:29.596Z", "sensor_id": "sensor-108", "bolge": "İç Anadolu", "sicaklik": 18.22, "nem": 56.2, "titresim": 0.173}`.

## 10.2 Üreticinin dört kusuru ve verideki kanıtı (Adım 3)

Üretici dört kusuru bilerek ekler: geç olay, tekrar, kirli kayıt ve çarpık anahtar. Tablo 19 her birine verimizden bir kanıt gösterir; ayrıntılı sayımlar sonraki başlıklardadır.

**Tablo 19 — Üreticinin dört kusuru ve verideki kanıt**

| Kusur | Veride kanıt | Kaynak (kanit) |
|---|---|---|
| **Geç olay** (yalnız akış) | İlk yığında `sensor-074`'ün son görülme anı 19:03:04, ötekiler ≈19:06 → ~3 dk geç. Konudan okunan 20 mesajda `sensor-108` olayı `olay_zamani` 20:46:29, öteki mesajlar 20:55:02 → 8 dk 33 s (≈8,6 dk) geç; 20 mesajın 6'sı 20:55:02 damgasının 3,7-8,6 dk gerisinde | akis-a-ilk-deneme.txt, adim3-ornek-olaylar.txt |
| **Tekrar** | Toplu: 6.116 satır bütün alanları aynı (%0,204); `sensor_id + olay_zamani` aynı, değer farklı 15 anahtar / 30 satır. Akış: 7.417 gönderilen ↔ 7.435 Kafka'da (+18, %0,24) | olcumler.csv adım 8 ve Z10; a6-kirli.txt; akis-a-ilk-deneme.txt |
| **Kirli kayıt** | En az 1 kusurlu satır 5.949 (%0,198); alan başına sayılar Tablo 26'da (Ek C) | a6-kirli.txt; olcumler.csv adım 6 Z10 ve adım 8 |
| **Çarpık anahtar** | Hacim **çarpık değil** (en büyük/medyan 1,02; en büyük anahtar %0,52). Çarpıklık **anomalide**: `sensor-060…069` %2,40 (tek tek %2,33–2,51), TX-200'ün kalan 14 sensörü %0,29 | a7-bolumleme.txt; olcumler.csv T2; grafik_bulgulari.md; sonuc_t2_sensor_anomali.csv |

Kit "birkaç anahtar olayların çoğunu üretir" diyor; bizim verimizde çarpıklık hacimde değil, anomali payındadır (ilk 10 sensör %29,4).

### Kirli kayıtların sayımı

Sayımı ham veride, tekrarlar atılmadan, 3.000.000 satır ve 14 gün üzerinde yaptık (`is/a6_kirli.py`, ana makinede `--driver-memory 2g` ile; kanit: a6-kirli.txt, 40 satır olcumler.csv adım 6 Z10; ikinci makinedeki kopya a6-kirli-furkan.txt, sayılar birebir aynı). En az bir alanı kusurlu satır **5.949**'dur (%0,198); geçersiz zaman damgası 0, ayrıştırılamayan JSON satırı 0'dır. Boş değer iki biçimde gelir (JSON'da anahtar yok ya da değer `null`) ve payları yaklaşık yarı yarıyadır; alan başına döküm Tablo 26'dadır (Ek C), karar tablosunda Tablo 20 bunları kullanır. Tekrar sayımı (6.116 fazla kopya, 15 anahtar / 30 satır) Bölüm 6.3'tedir.

### Anomali yoğunlaşması

Sensör başına olay sayısı hacim çarpıklığı göstermez (tekilleştirilmiş 14 günlük veride en çok/medyan 1,02). Anomali, sensörün kendi ortalamasından 3σ'dan uzak sıcaklık ya da titreşimdir. 2.992.700 olayın 11.975'i (%0,400) anomalidir. En çok anomali üreten 10 sensör anomalilerin **%29,4**'ünü üretir (eşit dağılsaydı %5,00); bunlar sensor-060…069'dur ve hepsi TX-200'dür (oranları %2,33-2,51; en yüksek sensor-069, 383/15.259, %2,51). Yani çarpıklık sensör hacminde değil anomali payındadır (Şekil 6).

## 10.3 Kirli veri kararları (Adım 6 ve 8)

**Tablo 20 — Kirli veri kararları**

| Kusur | Adet | Ne yaptık | Neden | Alternatif (neden değil) |
|---|---|---|---|---|
| Bütün alanları aynı tekrar | 6.116 | atıldı (`dropDuplicates`) | aynı olay iki kez sayılırsa sayımlar şişer; sayı üreticinin bildirdiğiyle eşleşti; `sensor_id + olay_zamani` aynı ama değer farklı 30 satır (15 anahtar) var, anahtar bazlı ayıklama bunları bozardı | `sensor_id + olay_zamani` ile ayıklamak: IoT'de kimlik alanı yok, aynı sensör aynı zamana farklı ölçüm üretebilir |
| `sensor_id` (ya da `olay_zamani`) boş | 1.184 (ham: 1.188 = 600 eksik + 588 null) | karantina tablosu `s3a://islenmis/iot_karantina/` | sensörü bilinmeyen satır hiçbir sensöre atfedilemez ama kanıt olarak durmalı | silmek: kayıp izlenemez ("hiçbir olay kaybolmamalı" ile çelişir); düzeltmek mümkün değil |
| `bolge` boş | 1.187 (ham: 1.191 = 589 eksik + 602 null) | `sensorler.csv`'den dolduruldu (`sensor_id` ile join) | bölge sensörün sabit özelliği; boyut tablosundan kesin bilinir | atmak: sağlam ölçümleri boşuna kaybettirirdi |
| `sicaklik` / `nem` / `titresim` boş | 1.155 / 1.238 / 1.167 (ham: 1.157 = 582 + 575 / 1.243 = 607 + 636 / 1.170 = 591 + 579) | satır kaldı; o ölçüm yalnızca kendi ortalamasına girmedi | diğer ölçümler geçerli; null'ı 0 yazmak ortalamayı bozardı | ortalamayla doldurmak: anomali tespitini yumuşatırdı |

Ham sayımlar tekrarlar atılmadan alındığı için tekilleştirilmiş sayılardan 2 ila 5 büyüktür; 5.949 kusurlu satırın bir kısmı tekrar olduğundan bu sayı da tekilleştirmeden sonra azalır. "Eksik" ve "null" payları işleme kararını değiştirmedi. Kontrol: 3.000.000 − 6.116 − 1.184 = 2.992.700 (hesap); olcumler.csv "temiz olay sayısı" 2.992.700 ile tutuyor.

Akışta anahtarı ya da zamanı boş kayıt pencerelenemediği için atılır (`olaylar` filtresi). Sayısı `a11_olc.py` çıktısındaki "Kafka'da kirli kayıt" satırında ayrıca ölçülür (%50 geç veri koşusunda 48 / 148.289 = %0,03, kanit: a11-gec-50.txt). Akış `sensor_id`'ye göre gruplandığı için `bolge` boş olması sonucu etkilemez; toplu hattaki doldurma (`sensorler.csv` join) akışta yapılmadı.

## 10.4 Grafikler ve bulgular (T1, T2)

![Bölge × Türkiye saati: ortalama sıcaklık ve titreşim (T1)](../analiz/grafik_t1_bolge_saat.png)

**Şekil 5 — T1, bölge × günün saati.** Bulgu: tüm 7 bölgede günlük sıcaklık tepesi Türkiye saatiyle 15:00'tedir ve günlük genlik 8,05–8,17 °C'dir; titreşim ortalaması en yüksek 20:00'de (0,2217), en düşük 11:00'de (0,2068) görülür (kanit: grafik_bulgulari.md, sonuc_t1_bolge_saat.csv).

![Sensör ve model başına anomali oranı (T2)](../analiz/grafik_t2_anomali.png)

**Şekil 6 — T2, anomali sıklığı.** Bulgu: TX-200'ün model düzeyindeki %1,17 oranı (diğer dört model %0,29–0,30) modelin tamamından değil, `sensor-060…069` aralığındaki 10 sensörden geliyor (%2,40; tek tek %2,33–2,51). TX-200'ün kalan 14 sensörü %0,29 ile diğer modellerle aynı düzeydedir; yüksek grup dışındaki en yüksek sensör %0,42'dir (kanit: grafik_bulgulari.md, sonuc_t2_sensor_anomali.csv).



# 11. Bu sistem nerede kırılır? (Z11)

Sekiz kırılma noktası listeledik; altısını gerçekten denedik (satır 1, 2, 3, 4, 5, 7). "Belirti" sütunu denenen satırlarda gerçekte gözlenen sonucu yazar; denenmeyen satırlarda "Denenmedi — beklenen: …" yazar ve denenmemiş satır sonuç gibi sunulmaz. Üç deney (Kafka, S3, geç veri) aşağıda ne gördük, neye baktık, ne yapardık diye anlatılmıştır; satır 4, 5 ve 7 tabloda tamdır.

**Tablo 21 — Kırılma noktaları**

| # | Kırılma noktası | Tetikleyen | Belirti (neye bakınca; gözlenen ya da beklenen) | Ne yaparız (üretimde) | Durum / kanıt |
|---|---|---|---|---|---|
| 1 | Tek Kafka düğümü, RF=1 | `docker compose stop kafka` (60 s) | **Gözlendi** (2 deneme): üretici olayları bellekte tutup Kafka dönünce gönderdi (kayıp 0). Akış işi 1. denemede **düştü** (`TimeoutException`), 2. denemede yığın 71 s sürüp tamamlandı ve iş **sürdü**. Checkpoint'ten yeniden başlatınca 41.401 olayda eksik 0, fazla 0 (11.1) | 3 düğüm RF=3, `min.insync.replicas=2`; akış işini otomatik yeniden başlatan denetleyici; üreticide kesinti süresine yetecek tampon/zaman aşımı | Denendi (ana makine); kanit: kirilma-deneyi-kafka.txt; olcumler.csv etiket `kafka-durdurma` |
| 2 | Tek S3 düğümü; atomik rename yok | `docker compose stop s3`, 3.000.000 satırlık `overwrite` yazarken | **Gözlendi:** ≈83 s kesintide iş **düşmedi**, görevler bekledi; yazma 13–18 s yerine 180,5 s (Delta) / 113,6 s (Parquet) sürdü. 5 dk kesintide iş ≈111–113 s sonra `UnknownHostException: s3` ile **düştü**: Delta önceki sürümü eksiksiz okudu (3.000.000 satır, `surum=1`); çıplak Parquet klasörü **boş** kaldı (veri kaybı) (11.2) | çoğaltmalı nesne deposu; işi yeniden deneyen iş planlayıcı (görev yeniden denemesi > 1); yazmayı Delta ile yap, çıplak `overwrite` kullanma | Denendi (ana makine); kanit: kirilma-deneyi-s3-*.txt; olcumler.csv adım 14 Z11 `s3-durdur-*`; betik `is/z11_s3_durdur.ps1` |
| 3 | Watermark ↔ 30 s uyarı çelişkisi; geç veri %50 | `uretici.py --gec-orani 0.5` | **Gözlendi:** A katmanının watermark'ıyla (30 s) sayıma girmeyen pay **%46,11** (66.392 / 144.000 olay); 12 dk watermark **0 eksik (%0)**. Bedel yazım gecikmesi: ortanca 780 s (wm12) ↔ 90 s (wm30) (11.3) | geç veriyi ayrı çıkışa yaz; uyarı için kısa, doğruluk için uzun watermark'lı iki katman; geç olay oranını izleyip watermark'ı ayarla | Denendi (ikinci makine); kanit: kirilma-deneyi-gec05.txt (= a11-gec-50.txt); olcumler.csv etiket `gec-50`. Konu 3 bölümlü (kit varsayılanı); sonraki Adım 11 koşuları N = 6 ile |
| 4 | Tepe yük (kart 8× = 480.000 olay/s; kit çok daha küçük hızda yetişemez) | `uretici.py --hiz` 200 → 500 → 1000 → 2000 → 5000, her biri 60 s (B katmanı, S3/Delta çıkışı) | **Gözlendi: kırılma yok.** Bütün yığınlarda işlem hızı girişin ≈2 katı, yığın süresi 11,9–15,2 s (tetik 30 s), "falling behind" 0; en yüksek giriş 4.621 olay/s'de işlem 9.489 olay/s. Kitin sınırı bu hızın üstünde; kartın tepesi bunun ≈104 katı | bölüm ve yürütücü artır, otomatik ölçekleme, geri basınç (`maxOffsetsPerTrigger`) | Denendi (ana makine): kirilma-deneyi-tepe.txt (betik `analiz/a11_tepe.py`); olcumler.csv `[tepe…]` satırları. Sınır: üretici 5000 isteğinde ≈4.943 olay/s'ye çıktı; daha yüksek hız tek üreticiyle denenmedi |
| 5 | Spark sürücü yığını (`spark.driver.memory=1g`, `local[*]`) | `is/a6_kirli.py` (3.000.000 satırı `persist` + `dropDuplicates`) varsayılan 1 GB sürücü belleğiyle | **Gözlendi (istenmeden):** ikinci makinede (Docker 7,6 GB) `OutOfMemoryError: Java heap space`, görev 1 kez başarısız, çıkış kodu 52; `--driver-memory 2g` ile tamamlandı. Bu yapılandırma sınırıdır, Docker belleği değil. "İki işi aynı anda başlatma" denenmedi (tasarım kararı: aynı anda tek Spark işi) | bellek payı ölçüyle verilir, ham veriyi çeken işe ayrı yürütücü; kümede yürütücü bellek sınırı | Denendi: kirilma-deneyi-bellek.txt (hata), a6-kirli.txt (başarılı koşu) |
| 6 | Checkpoint kaybı | `_checkpoint/` silinir, iş `--baslangic latest` ile başlar | **Denenmedi — beklenen:** olay kaybı (eksik > 0) ya da çift işleme | checkpoint'i dayanıklı depoda tut, silmeyi engelle | Denenmedi; planlanan deney yok (isteğe bağlı, `adim11-komutlar.md` §4.5) |
| 7 | Akış işi çöküşü | `pkill -9 -f SparkSubmit` (B katmanı, 5. dakikada), 1,5 dk sonra aynı komutla yeniden başlatma | **Gözlendi:** iş checkpoint'ten devam etti, ilk yığın biriken 10.062 olayı işledi; 54.312 olayda **eksik 0, fazla 0, iki kez yazılan pencere 0**; Delta sürümleri 0–25 kesintisiz | işi otomatik yeniden başlatan denetleyici (kümede yeniden başlatma politikası), checkpoint dayanıklı depoda | Denendi (ana makine): a11-yeniden-baslatma.txt, -tarihce.txt, uretici-yeniden-baslatma.txt; olcumler.csv etiket `yeniden-baslatma` |
| 8 | Kafka karma dengesizliği bölüm artınca | bölüm sayısını 12'ye çıkarmak | **Ölçüldü (deney değil, risk):** en yüklü bölüm ÷ ortalama 1,35 (crc32) | anahtar tuzlama ya da daha az bölüm | a7-bolumleme.txt |

## 11.1 Kafka'nın durması (satır 1)

B katmanı çalışırken üretici 10 dk boyunca saniyede ~100 olay gönderdi. 3. dakikada `docker compose stop kafka`, 60 s sonra `docker compose start kafka` verdik (konu 6 bölüm, RF=1; deney iki kez yapıldı).

**Ne gördük.** Üretici iki denemede de durmadı: olayları bellekte tuttu ve Kafka dönünce gönderdi (2. denemede 59.190 gönderilen + 119 tekrar = 59.309 mesaj; kayıp yok). Akış işinin sonucu zamanlamaya bağlıydı. 1. denemede yığın Kafka'yı 60 s'den uzun beklediği için `TimeoutException` ile iş düştü (yerel kipte görev bir kez denenir); 2. denemede yığın 71 s sürüp tamamlandı ve sonraki yığın biriken 8.870 olayı işledi. İş checkpoint'ten yeniden başlatılınca kesintiyi kapsayan 9 kapanmış pencerede 41.401 olayın tamamı sayıldı (eksik 0, fazla 0, aynı pencere iki kez yazılmış 0).

**Neye baktık.** Üretici çıktısına, akış işinin `--ilerleme` satırlarına ve hata günlüğüne, `a11_olc.py --etiket kafka-durdurma` çıktısına.

**Ne yapardık.** Kafka'yı 3 aracı, RF=3, `min.insync.replicas=2` ile kurardık; tek aracının durması kesinti olmazdı. Düşen akış işini kendiliğinden yeniden başlatan bir denetleyici ekler (deney, işin checkpoint'ten kayıpsız döndüğünü gösterdi; eksik olan otomatik yeniden başlatmadır) ve üreticinin teslim zaman aşımını beklenen en uzun kesintiye göre seçerdik.

**Sınırlar.** Kesinti yalnızca 60 s'dir; üreticinin varsayılan zaman aşımını (5 dk) aşan kesinti denenmedi, orada olay kaybı beklenir. 1. denemede kurtarma ölçülemedi (betik konuyu sildi), kurtarma ölçümü 2. denemedendir. Kesinti "kapsayıcı yok" biçimindedir; ağ bölünmesi denenmedi. Tek koşu, ana makine (kanit: kirilma-deneyi-kafka.txt, uretici-kafka-durdurma.txt, a11-kafka-durdurma.txt).

## 11.2 Toplu iş yazarken S3'ün durması (satır 2)

3.000.000 ham olay `surum=1` olarak yazılıydı; aynı veriyi `surum=2` olarak `overwrite` ile üzerine yazarken, 16 görevin 2'si (Parquet-60'ta 11'i) bitince `docker compose stop s3` verdik. Kesintiyi 60 s ve 300 s hedefiyle, Delta ve çıplak Parquet için ayrı ayrı denedik (4 koşu, `is/z11_s3_durdur.ps1`).

**Ne gördük.** ≈83 s kesintide iş düşmedi: görevler bekledi (başarısız görev 0), yazma Delta'da 180,5 s, Parquet'te 113,6 s sürdü (kesintisiz 13–18 s) ve iki tablo da yeni sürümle tam okundu. Uzun kesintide iş ≈111 s (Delta) ve ≈113 s (Parquet) sonra `UnknownHostException: s3` ile düştü (Docker'ın iç DNS'i `s3` adını çözemiyor, yeniden denemeler tükeniyor, Spark yerel kipte görevi bir kez deniyor). Delta önceki sürümü eksiksiz okudu (3.000.000 satır, hepsi `surum=1`); çıplak Parquet klasörü tamamen boş kaldı (`overwrite` eski dosyaları baştan silmişti; `UNABLE_TO_INFER_SCHEMA`): **veri kaybı**.

**Neye baktık.** Betiğin 10 s'de bir Spark UI'dan aldığı aşama durumuna (bitmiş/çalışan/başarısız görev, yazılan MiB), hata satırlarına ve ardından tabloyu okuyan denetime.

**Ne yapardık.** Nesne deposunu çoğaltmalı kurardık (tek düğüm tek hata noktasıdır) ve iş planlayıcıda görev ve iş yeniden denemesini açardık (`spark.task.maxFailures` > 1). Toplu çıktıyı çıplak `overwrite` ile değil Delta ile yazardık: kesinti uzasa da okuyucu son tutarlı sürümü görür ve iş güvenle yeniden çalıştırılabilir (idempotent).

**Sınırlar.** Eşik ≈83 s ile ≈111 s arasındadır; ara süreler denenmedi. Eşiği istemci ayarları (Hadoop S3A ve AWS SDK yeniden denemeleri) belirler; kitin varsayılanlarını kullandık. Kesinti "kapsayıcı yok" (DNS çözülmüyor) biçimindedir; ağ bölünmesi ya da yavaş S3 farklı davranabilir. Her durum için tek koşu, ana makine.

## 11.3 Geç veri %50 (satır 3)

Üretici 147.958 olay gönderdi; Kafka'da 148.289 mesaj vardı (+331 tekrar, 48 kirli; tekil geçerli 147.910). Aynı akıştan iki Delta tablosu yazdık: 12 dk watermark'lı doğruluk katmanı (`wm12`) ve 30 s watermark'lı deney katmanı (`wm30`, A katmanının ayarı).

**Ne gördük.** `wm12` kapanmış 23 pencerede olması gereken 90.837 olayın tamamını saydı (eksik 0, %0). `wm30` kapanmış 34 pencerede 144.000 olayın yalnızca 77.608'ini saydı; **66.392'si (%46,11) sayıma girmedi**, çünkü geç gelen olay watermark'ın gerisinde kaldı ve atıldı. İki tabloda da aynı pencere iki kez yazılmadı (0). Bedel gecikmededir: pencere sonundan yazıma kadar ortanca süre `wm12`'de 780 s, `wm30`'da 90 s'dir (%95'lik: 780 s ve 480 s).

**Neye baktık.** `a11_olc.py --etiket gec-50` çıktısındaki `[wm30] eksik (sayıma girmeyen)` ve `[wm12] ... yazım gecikmesi` satırlarına; sayılar olcumler.csv'de `[gec-50/wm30]` ve `[gec-50/wm12]` satırlarındadır.

**Ne yapardık.** Hızlı uyarıyı kısa watermark'lı katmanda tutar ve sayımı "geçici" diye işaretlerdik; kesin sayı için uzun watermark'lı ikinci katman kurar (ya da geç olayları ayrı çıkışa yazıp düzeltir), geç olay oranını sürekli ölçüp watermark'ı buna göre seçerdik. Hangisinin doğru olduğu iş sorusuna bağlıdır: 30 s'lik uyarı ile doğru sayım birlikte bedelsiz olmaz.

**Sınırlar.** Pencere karşılaştırması, koşu başlamadan önce üretilmiş geç olayların düştüğü pencereleri de içerir; bu yüzden `wm30` eksiği gerçek payı bir miktar abartabilir. 12 dk watermark'lı katmanda ilk pencere ≈13. dakikada kapandığından koşunun son ≈12 dakikası karşılaştırılmadı; bu yüzden kapanmış pencere sayıları farklıdır (23 ve 34). Tek koşu, ikinci makine, konu 3 bölümlü (kanit: kirilma-deneyi-gec05.txt = a11-gec-50.txt, akis-gec-50.txt, uretici-gec-50.txt).

# 12. Yapay zekâ kullanım beyanı (Z12)

Yönerge [1] proje kodunda yapay zekâyı serbest bırakır, beyanı zorunlu kılar: hangi araç, hangi adımda, ne kadarı. Tablo 22 bu beyanı üye bazında verir.

**Tablo 22 — Yapay zekâ kullanımı** (araç ayrıntısı: Claude Opus yönetici, kod ve metni yazan Claude Sonnet alt-ajanları; üçüncü satır Anthropic'in claude.ai sohbeti ve masaüstü uygulaması)

| Araç | Adım / iş | Ne kadarı | Kim |
|---|---|---|---|
| Claude Code (Opus + Sonnet alt-ajanlar) | `a6_kirli.py`, `z1_olcek.py`, `grafikler.py`, rapor iskeleti ve derleme, `z11-gec05-komutlar.md`, Docker Desktop arıza giderme, `a6_kirli` bellek hatası teşhisi | kodun ve rapor iskeletinin büyük kısmı YZ taslağı; sayılar betik çıktılarından alındı, kararlar ve bulgular Furkan tarafından kontrol edildi (ör. T2 bulgusu düzeltildi). **[ bu projedeki payımın yaklaşık %70'i yapay zeka ile yazıldı; kalanı kararlar, kontrol ve yorumdur.]** | Furkan |
| Claude Code (Opus) | Kit kurulumu ve Windows düzeltmeleri; Adım 6, 8, 9, 10, 12 betikleri ve explain yorumu; Spark UI görüntüleri; Z11 S3 deneyi; Z0 omurga şeması ve garanti tablosu; Kafka bölüm hızı ve ön toplama ölçümleri; sunum taslağı; ölçümlerin ana makinede çalıştırılması; rapor Bölüm 3 (Şekil 1, Tablo 2), 6.2 (Tablo 13), 5.2–5.3, 9.1–9.2, Şekil 1–4 ve Z11 S3 satırı | kodun ve bu bölümlerin metninin tamamına yakını YZ ile yazıldı ve çalıştırıldı; iş sırası ve kararlar Reyhan'ın yönlendirmesiyle; sayılar betik çıktılarından alındı. **[Bu projeyi yaparken yapay zeka kullanım oranım %75 civarındaydı, gerekli kontrolleri yöenrgeleri, konutları ve benzeri işleri yapay zeka kullanmadan yaptım.]** | Reyhan |
| Claude (claude.ai, masaüstü) | `akis_hatti.py`, `a7_bolumleme.py`, `a11_olc.py`, `adim11-komutlar.md` | Bu dosyaların kodunun ve metninin taslağı YZ ile yazıldı, Reyhan'ın makinesinde çalıştırılıp düzeltildi; kararlar (iki katman, bütün alanlara göre tekrar, bölüm sayısı) Ozan'ın onayıyla. Ozan'ın bu işlerdeki payının yaklaşık %70'i YZ ile yazıldı (kod ve metin taslağı); kalan %30 mimari ve deney kararları, sonuçların yorumu ve ekip koordinasyonudur. | Ozan |

Mimari kararların gerekçeleri ölçümlerle ekip tarafından doğrulanmıştır; YZ çıktısı olduğu gibi benimsenmemiştir. Rapordaki bütün sayılar `kanit/olcumler.csv` ve `kanit/*.txt` ile karşılaştırıldı (Adım 16.5, `analiz/rapor_kontrol.py`): eşleşmeyenler yalnızca bölüm numaraları, tarih ve saatler, ders notundaki başvuru değerleri ve bunlardan yapılan hesaplardır; ölçülmemiş bir değer ölçüm gibi yazılmamıştır.

# 13. Katkı beyanı

Üyelerin yaptığı işler Tablo 23'tedir. Z0 ve Z11 ortak yazıldı.

**Tablo 23 — Katkı beyanı**

| Üye | Yaptığı işler | Onay (imza / tarih) |
|---|---|---|
| Reyhan | Depolama ve toplu hat: Z2, Z4, Z5, Z7; ölçüm makinesi (kit kurulumu, bütün ana makine ölçümleri), toplu veri üretimi, Delta; Z11 S3 durdurma deneyi; Z6 servis deposu (MongoDB), Z9 pano ve Z0 şema + garanti tablosu (sahipsiz kalemlerden üstlenildi) | **[Didem Reyhan Akan, 11.12.2026]** |
| Ozan | Akış hattı ve bölümleme: Z3, Z8; Kafka konu tasarımı, `akis_hatti.py`, `a7_bolumleme.py`, `a11_olc.py`, Adım 11 deney tasarımı (watermark, yeniden başlatma, Kafka durdurma, tepe yük); Z0 ve Z6 taslak kararları (erişim deseni, PACELC); servis deposunun uygulaması ve panonun yapımı Reyhan'dadır | Ozan Aydoğan, 11.12.2026 |
| Furkan | Veri kalitesi ve bulgular, rapor: Z1, Z10; Adım 3 (veri sözlüğü, dört soru, KVKK); Z11 `--gec-orani 0.5` deneyi (`analiz/z11-gec05-komutlar.md`; sonuç kanit/kirilma-deneyi-gec05.txt) ve bellek hatası (kanit/kirilma-deneyi-bellek.txt); Z11 tablosunun derlenmesi | **[Furkan Bağcı, 11.12.2026]** |

**[BEKLİYOR: katkı beyanının raporun son sayfasında ve SABIS'te yüklenmesi — Herkes]**

<div style="page-break-before: always"></div>

# Ekler

## Ek A — Ortam kanıtı, sürümler ve ölçüm makineleri

**Sürümler** (kanit: surumler.txt; çalışan kapsayıcılardan ve `spark-defaults.conf`'tan, 10.12.2026): Apache Kafka 4.0.0 (KRaft) · SeaweedFS 4.48 · Apache Spark 3.5.3 (Scala 2.12, Java 17) · Delta Lake 3.2.1 (`delta-spark_2.12`) · hadoop-aws 3.3.4 · spark-sql-kafka 3.5.3 · MongoDB 7.0.50 · confluent-kafka / librdkafka 2.6.1 · pymongo 4.10.1 · Python 3.12.16 (`araclar`). 

- **Ana ölçüm makinesi:** MONSTER ABRA A5 · i7-11800H 8 çekirdek/16 iş parçacığı · 32 GB RAM (Docker'a 15,5 GB, 16 CPU) · Windows 11 Pro · Docker 29.6.2 / WSL 2 (kanit: ortam.txt). Resmi ölçümlerin tamamı bu makinede alındı.
- **İkinci ölçüm makinesi:** i7-12700H 20 iş parçacığı · 16 GB RAM (Docker'a 7,6 GB) · Windows 11 Pro. Yalnızca geç veri %50 deneyi (kanit: a11-gec-50.txt), bellek hatası (kanit: kirilma-deneyi-bellek.txt) ve `a6_kirli` doğrulama kopyası (kanit: a6-kirli-furkan.txt) için kullanıldı.

![Ortam doğrulama çıktısı](../kanit/ortam.png)

**Şekil 7 — Ortam kanıtı.** PowerShell'de `docker compose ps` 4 kapsayıcıyı gösterir (kafka ve s3 healthy); `dogrula.py` + `dogrula_spark.py` çıktısında hiç ❌ yoktur. Metin çıktısı kanit/ortam.txt'tedir: Kafka yaz→oku, S3 kovalar, DuckDB s3:// Parquet, Spark → S3 Parquet (1000 satır), Delta (bu koşuda 4 sürüm; ekran görüntüsü sonraki koşudan, 8 sürüm; zaman yolculuğu), Spark → Kafka; hepsi ✅.

## Ek B — Veri sözlüğü (Adım 3)

Kaynak: `uretici.py --sablon iot`; Kafka mesajı JSON'dur; şema `is/akis_hatti.py` içindeki `SEMA`'dır. Kit ve üretici birim yazmaz (`araclar/uretici.py`, `BOLGE_SICAKLIK` ve iot şablonu); aşağıdakiler kodun ima ettiği birimlerdir. Sıcaklık: bölge tabanları 12–30 ve gündüz/gece sinüsü ±4 olduğundan °C kabul edilir (nem `70 − taban + (s mod 7)` formülüyle, bölge sıcaklığı arttıkça düşen % bağıl nem gibi davranır). Titreşim: üretici birim vermiyor; g (yerçekimi ivmesi) varsaydık, yalnızca göreli okunmalıdır (normal ≈0,2, anomali 1,5–4,0).

**Tablo 24 — Olay tablosu** (Kafka konusu `sensorler`; `s3://ham/iot/tarih=…/`)

| Alan | Tip | Anlam | Örnek / aralık (kaynak) |
|---|---|---|---|
| `olay_zamani` | STRING (zaman damgası metni); Spark'ta TIMESTAMP'e çevrilir | ölçümün alındığı an (olay zamanı; geç olayda gönderim anından önce) | `2026-12-09 19:03:04` (akis-a-ilk-deneme.txt, `sensor-074` son görülme) |
| `sensor_id` | STRING | sensör kimliği, Kafka anahtarı | `sensor-074`; `sensor-001`…`sensor-200` (200 sensör) |
| `bolge` | STRING | sensörün bölgesi | Akdeniz, Marmara, Ege, Karadeniz, İç Anadolu, Doğu Anadolu, Güneydoğu (sonuc_t2_sensor_anomali.csv) |
| `sicaklik` | DOUBLE | sıcaklık | normal: bölge ortalamaları 11,3–29,0 (a1-esik.txt); anomali örneği 50,97 (akis-a-ilk-deneme.txt, `sensor-118`) |
| `nem` | DOUBLE | bağıl nem | örnekler 46,4–70,0 (akis-a-ilk-deneme.txt, pencere maksimumları) |
| `titresim` | DOUBLE | titreşim şiddeti | normal 0,2–0,32; anomali örneği 2,492 (`sensor-118`) |

**Tablo 25 — Boyut tablosu `sensorler.csv`** (`s3://ham/boyut/iot/`, 200 satır)

| Alan | Tip | Anlam | Örnek |
|---|---|---|---|
| `sensor_id` | STRING | birleştirme anahtarı | `sensor-069` |
| `bolge` | STRING | sensörün bölgesi (boş `bolge`'yi doldurur) | Güneydoğu |
| `model` | STRING | cihaz modeli: TX-200, TX-100, SN-10, SN-12, KM-5 | TX-200 |
| `kurulum_yili` | INT | kurulum yılı | 2020 |

Örnek satır: `sensor-069`, Güneydoğu, TX-200, 2020 (kanit: sonuc_t2_sensor_anomali.csv).

## Ek C — Ek ölçümler ve komutlar

Tam ölçüm defteri kanit/olcumler.csv'dir; kanıt dosyaları kanit/ klasöründedir.

**Küçük dosya hesabı (Bölüm 5.2).** Ölçekli hesap (`analiz/a6_kucuk_dosya.py`, kanit: a6-kucuk-dosya.txt; Bölüm 4'ün sayılarıyla: 1095 günde 63,08 TiB Parquet, günde ≈ 59,0 GiB): dosyalar 128 MiB'a birleştirilirse günde ≈ 472, 1095 günde ≈ 517 bin dosya olur. Akış işi her 10 s'lik yığında bölüm başına bir dosya yazsaydı (örnek: 12 bölüm) günde 8.640 × 12 = 103.680 dosya, ortalama ≈ 0,58 MiB olurdu; bu, iskeletin 0,38 MiB'lık dosyalarıyla aynı düzeydir. 1095 günde ≈ 113,5 milyon dosya, yani ≈ 220 kat fazla dosya demektir. S3'te bir listeleme isteği en çok 1.000 anahtar döndürdüğünden tabloyu listelemek ≈ 113.500 istek tutar ve tek günlük sorgu 472 yerine 103.680 dosya açar. Bu yüzden düzen (c) seçildi; sürekli yazılan tablolarda düzenli birleştirme (Delta'da `OPTIMIZE`) gerekir.

**Watermark deneyi notları (Bölüm 8.4).** "Koşu içi" satırı, üretici başlamadan önceki dakikalara düşen pencereleri dışarıda bırakır (`a11_olc.py --kosu-basi`); bu pencereler yalnızca geç olaylardan oluştuğu için payı ~2,5–4 puan şişiriyordu. Gönderilen ile Kafka'daki fark tekrar + kirli kayıttır. 

**Okuma süresi ve alım hızı hesapları (Bölüm 4).** 69,35 TB = 69.350.000 MB ÷ 5.000 MB/s (NVMe) = 13.870 s ≈ 3,9 saat; ÷ 200 MB/s (HDD) = 346.750 s ≈ 4,0 gün; ÷ 125 MB/s (1 Gb/s ağ) = 554.800 s ≈ 6,4 gün; ÷ 1.250 MB/s (10 Gb/s ağ) = 55.480 s ≈ 15,4 saat. Ham 814,79 TB'ı bir NVMe ile okumak 162.958 s ≈ 1,9 gün sürer. Alım hızı: 1×: 68,40 ÷ 125 = %54,7 (tek 1 Gb/s bağın yarısından fazlası), ÷ 200 = %34 (HDD). 10×: 684 MB/s > 125 (1 Gb/s), > 200 (HDD), > 550 (SATA SSD); 10 Gb/s ağ ve NVMe'ye hâlâ sığar (684 < 1.250). 100×: 6.840 MB/s > 5.000 (NVMe) ve > 1.250 (10 Gb/s).

**Ön toplama ölçümü (Bölüm 4).** Ölçtük (`is/a4_on_toplama.py`, kanit: a4-on-toplama.txt). Toplu verimizde 1 dk'lık sensör özeti satırı yalnızca 1,42 kat azaltıyor (2.992.700 → 2.108.042 satır); Parquet zstd boyutu 1,04 kat azalıyor (30,22 → 29,01 MiB). Neden: veri seyrek, 200 sensör × 20.160 dakikada hücre başına 0,742 olay düşüyor. Kart hızında sensör×dakika başına olay sayısı 3.600.000 ÷ sensör sayısıdır (hesap; kart sensör sayısını vermiyor), yani 10.000 sensörde satır en çok ≈360 kat azalır. 

**Tablo 26 — Ham veride alan başına kusur** (kanit: a6-kirli.txt; Bölüm 10.2 ve Tablo 20 bu sayıları kullanır)

| Alan | Anahtar eksik | Değer null | Toplam | Eksik payı |
|---|---|---|---|---|
| `olay_zamani` | 0 | 0 | 0 | - |
| `sensor_id` | 600 | 588 | 1.188 | %50,5 |
| `bolge` | 589 | 602 | 1.191 | %49,5 |
| `sicaklik` | 582 | 575 | 1.157 | %50,3 |
| `nem` | 607 | 636 | 1.243 | %48,8 |
| `titresim` | 591 | 579 | 1.170 | %50,5 |

İki biçim yaklaşık yarı yarıyadır (%48,8-50,5); üretici "boş"u rastgele iki yolla üretiyor. Spark şemayla okurken ikisini de `null` görür, bu yüzden hat için pratikte fark yoktur (ayrı bir deneyle doğrulanmadı). Bu sayılar toplu işin sayılarından biraz büyüktür (ör. `sensor_id` 1.188 ↔ 1.184, `bolge` 1.191 ↔ 1.187), çünkü toplu işin sayıları tekrarlar atıldıktan sonra alınmıştır (olcumler.csv adım 8).

Raporda geçen başlıca komutlar ve ayarlar:

- A1 eşikleriyle akış hattı: `--esik-sicaklik 34.5 --esik-titresim 0.5`
- Kafka bölüm hızı: `kafka-producer-perf-test`, 2.000.000 kayıt × 143 bayt, `acks=all` (`is/a11_kafka_perf.py`)
- Geç veri koşuları: `uretici.py --gec-orani 0.3` ve `--gec-orani 0.5`; analiz `a11_olc.py --etiket gec-50`, `--kosu-basi` (komutlar `analiz/adim11-komutlar.md` §2, `analiz/z11-gec05-komutlar.md`)
- Yeniden başlatma: `--watermark-b "3 minutes"`, `--gec-en-fazla-dk 2`, `pkill -9 -f SparkSubmit` (`adim11-komutlar.md` §4)
- Kırılma deneyleri: `docker compose stop kafka` / `start kafka`, `docker compose stop s3` (`is/z11_s3_durdur.ps1`), `uretici.py --hiz` 200 → 5000 (`analiz/a11_tepe.py`)
- Pano: `--aralik 10 --tur 0` (`is/pano.py`)
- Kirli veri sayımı: `is/a6_kirli.py --driver-memory 2g`

## Ek D — Kaynakça

1. BSM 461 Büyük Veriye Giriş — Dönem Projesi Ödevi yönergesi (`Proje-Odevi.pdf`): Adım 3 (dört soru), Bölüm 4 bileşen tanımları (Z0–Z12), Z12 yapay zekâ beyanı kuralı.
2. BSM 461 proje kiti: https://github.com/sumeyyekaynak/bsm461-proje-kit (`README.md` §8 tek bilgisayar sadeleştirmeleri; `docker-compose.yml`, `uretici.py`, `dogrula*.py`). Bölüm 3'te ve ortam doğrulamasında (Ek A) kullanıldı.
3. H1 ders notu — Veri Tek Makineye Sığmadığında (BSM 461, Hafta 1): §5 (1 TB okuma hızları: HDD, SATA SSD, NVMe, ağ), §7 (tek makine sınırları ve bantlar); Bölüm 4'te kullanıldı.
