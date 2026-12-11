# Eksikler listesi — BSM 461 · grup B221210068 (9 Aralık 2026 gece durumu)

Teslim: **11 Aralık 2026 Cuma 23.59** (SABIS: rapor + sunum PDF + katkı beyanı; GitHub: kod + kanit + `teslim` etiketi).
Durum: ✅ kanıt depoda · ⏳ kısmen / taslak / zamanlandı · ❌ yok. Kaynak: depo içeriği (`kanit/`, `is/`, `analiz/`, `rapor/`), `EKIP_NOTLARI.md`.

## Adım 1–18 "Bitti sayılır" ölçütleri

| Adım | Ölçüt | Durum | Sahip | Not / eksik |
|---|---|---|---|---|
| 1 Grup, şablon | depo açık, üç üye erişiyor, şablon + grup kodu belli | ⏳ | Furkan | Şablon IoT, kod B221210068, depo var. üç üye de push ediyor (Furkan erişimi tamam, 10 Ara); şablon onayı yok; şube = 1-A (SABIS); dosya adı kalıbı (1A mı 1-A mı) ekip kararı bekliyor |
| 2 Kit, doğrulama | ortam.png'de ❌ yok, ≥1 üyede çalışıyor | ✅ | Reyhan | `kanit/ortam.png`, `ortam.txt`. Ozan'da Docker yok; Furkan'ın makinesinde Docker çalışıyor (gec-50, bellek ve `a6-kirli-furkan.txt` koşuları oradan; ölçüt yalnız ≥1 üye) |
| 3 Veri tanıma | 4 soru yazılı, 4 kusura örnek | ⏳ | Furkan | Rapor taslağında (Bölüm 2, 10.2, Ek B). `a6_kirli.py` kesin kusur sayımı yapıldı ✅ (`kanit/a6-kirli.txt`, ana makinede; Furkan makinesi kopyası `kanit/a6-kirli-furkan.txt` ile birebir aynı: eksik/null ayrımı, tekrar (a) 6.116 ve (b) 15 anahtar / 30 satır). 20 mesaj örneği ✅ (`kanit/adim3-ornek-olaylar.txt`, rapora işlendi). Eksik: A1 eşik değerleri |
| 4 Ölçek (Z1) | her sayının birimi ve kaynağı | ✅ | Furkan | `kanit/z1-olcek.txt` sayıları rapora işlendi. H1 eşik tablosu karşılaştırması rapora işlendi ✅ (hesap); ön toplama ölçüldü ✅ (`a4_on_toplama.py`: 1 dk özet satırı 1,42×, bayt 1,04× düşürüyor, veri seyrek); kalan BEKLİYOR: ölçek çarpanı (Ozan tepe yük deneyi) |
| 5 Mimari taslağı | taslak depoda, üç üye anlaştı | ⏳ | Reyhan (Ozan'ın taslağıyla karşılaştırılacak) | Şema depoda: `kanit/mimari.png` + `mimari.svg` (`analiz/mimari_ciz.py`), rapor Şekil 1. Eksik: üç üyenin onayı (13.00 toplantısı) |
| 6 Toplu veri + Parquet | her biçim/kodek kararının yanında sayı | ✅ | Reyhan | `a6-bicim.txt`, `a6-duzen.txt`, `olcumler.csv`. Adım 6.5 kirli sayım ✅: toplu işin sayıları olcumler.csv'de, Furkan'ın ham veri sayımı `a6-kirli.txt` + olcumler.csv adım 6 Z10 (40 satır, ana makinede; Furkan'ın koşusu `a6-kirli-furkan.txt` ile aynı) |
| 7 Bölümleme | anahtar dengesi sayısı + tekrar sayısı | ✅ / ⏳ | Ozan (+Reyhan ölçüm) | `a7-bolumleme.txt` (1,02; crc32 1,09/1,22/1,35), tekrar 6.116 / +18. Kafka bölüm hızı ölçüldü ✅ (`is/a11_kafka_perf.py`, `kanit/a11-kafka-perf.txt`, Tablo 15: 1 bölüm 91,40 MB/s → formülle en az 2, öneri 6). Eksik: N kararı, PACELC ve C/A kararı (Ozan) |
| 8 Toplu iş | explain yorumu, Spark UI, önce/sonra, 2 grafik | ✅ | Reyhan, Furkan | explain, UI (3 png), önce/sonra, iki grafik (`analiz/grafik_t1_bolge_saat.png`, `grafik_t2_anomali.png`) ve T1/T2 CSV'leri hazır |
| 9 Servis deposu | erişim deseni tablosu + gerekçe | ✅ | Reyhan (Ozan'ın payından alındı) | MongoDB; `is/servis_hazirla.py` + `is/servis_yukle.py` → `kanit/servis-mongo.txt`; Tablo 18 (5 erişim deseni, p99 0,36–0,53 ms ≤ 50 ms), Tablo 19 (saat belgesi ↔ kova ↔ dizinsiz), shard anahtarı hesabı, garanti tablosu satırı. Açık: akışın `sensorler.son`'a upsert'i tasarım, kodlanmadı |
| 10 Delta (Z7) | iki sürüm, zaman yolculuğu, yarıda kesme sonucu | ✅ | Reyhan | `a10_delta.py` (MERGE düzeltmesi, 3 sürüm, versionAsOf/timestampAsOf), `a10_kes.sh` (Ctrl+C ve kill -9, Delta ↔ Parquet). Rapor 5.2 ve 5.3 (Tablo 6a, 6b) yazıldı; `kanit/a10-*.txt` |
| 11 Akış hattı | iki geç-veri oranı ölçümü + yeniden başlatma sonucu | ✅ | Ozan (+Reyhan makine) | Ana makinede, konu 6 bölüm (10 Ara 21.10–22.55): kart %15 (`a11-kart-15.txt`), %30 (`a11-gec-30.txt`), yeniden başlatma `kill -9` (`a11-yeniden-baslatma.txt` + `-tarihce.txt`: eksik 0, fazla 0, çift 0). Rapor Tablo 17 ve teslim garantisi paragrafı dolduruldu. Kalan: "son 10 dk" tanımı BEKLİYOR'u (Ozan) |
| 12 Pano (şablon 3) | bir pano / ekran görüntüsü | ✅ | Reyhan (sahipsizdi) | Python HTML pano, MongoDB'den: `is/pano.py` → `analiz/pano.html`, `kanit/pano-1.png` (Şekil 4), 10 s yenileme, üretim 11,82 ms; rapor 9.2 |
| 13 Veri kalitesi (Z10) | KVKK notu, kirli veri tablosu, iki grafik | ✅ / ⏳ | Furkan | KVKK, tablo (eksik/null ayrımlı, ham 5.949 kusurlu satır), iki grafik ve sensör bulguları (6 sessiz + 4 kayıplı sensör, anomali ilk 10 sensör %29,4) raporda. KVKK hükmü 20 mesaj örneğiyle doğrulandı ✅ |
| 14 Kırılma (Z11, %20) | ≥3 nokta tabloda, ≥1 denendi + `kanit/kirilma-deneyi.*` | ✅ | Herkes | Tabloda 8 satır, **6'sı denendi**: bellek OOM, geç veri %50 (Furkan), S3 durdurma (4 koşu), Kafka durdurma (2 deneme, `kirilma-deneyi-kafka.txt`), tepe yük (`kirilma-deneyi-tepe.txt`), akış işi çöküşü (`a11-yeniden-baslatma.txt`) (Reyhan makinesi). Denenmeyen: checkpoint kaybı (isteğe bağlı), bölüm dengesizliği (ölçüm, deney değil) |
| 15 Mimari son hâli | "?" yok, tablo dolu, sürümler | ✅ | Reyhan + Ozan | Kutular dolu, sürümler yazılı (`kanit/surumler.txt`), Tablo 4 8 ok × 3 soru, boş hücre yok. Kafka okları (2, 3) Kafka durdurma ve yeniden başlatma deneyleriyle "Denendi" oldu. A katmanı → MongoDB kesik ok (tasarım). Kalan: N kararı BEKLİYOR'u (Ozan; deneyler 6 bölümle yapıldı) |
| 16 Rapor | ≤25 sayfa (ek hariç), her bileşen başlığı, sayılar ölçümle eşleşmiş | ⏳ | Furkan | `rapor/rapor.md` 13 başlık + ekler; tablolar 1-27, şekiller 1-6 sıralı numaralı (Şekil 2-3 Spark UI, Şekil 4 pano: Reyhan) ve başlıklı ✅; Ek D kaynakça yalnız atıf yapılanlar ✅; Özet 3 bulgu (kaynaklı) ✅. Açık: BEKLİYOR etiketleri (Ozan/Reyhan/Furkan bölümleri), sayı çapraz kontrolü, YZ ve katkı beyanı |
| 17 Son kontrol | sıfırdan çalıştırma, teslim etiketi, SABIS yükleme | ⏳ | Herkes (kodu en az yazan üye çalıştırsın) | Ön deneme ✅ (Reyhan + Claude, 10 Ara 02.20–02.55): GitHub'dan temiz klon, boş Docker ciltleri (ayrı proje adı), README sırasıyla bütün adımlar. 2 hata bulundu ve düzeltildi: `toplu_is.py` artık `islenmis/iot/` yazmadığı için `a6_duzen.py` ve `a7_bolumleme.py` düşüyordu → kitin iskeleti `is/toplu_is_iskelet.py` olarak geri kondu; yerel Python için `pandas matplotlib` gereksinimi README'ye yazıldı. Sayımlar birebir aynı, yalnız süreler oynuyor. Kalan: resmî deneme (kodu en az yazan üye), `git tag teslim`, SABIS |
| 18 Sunum | 10 dk'da biter, her üye her kararı açıklar | ⏳ | Herkes | Taslak ✅ `sunum/sunum.html` → `sunum/BSM461_Proje_1A_B221210068_sunum.pdf` (7 slayt, yönerge §8.2 sırası, ilk slayt şema). Eksik: 5–7 dk akış gösterimi + yedek ekran kaydı (Ozan, 13.30 koşusu); anlatan dağılımı (öneri slaytlarda) 13.00'te kesinleşir; prova |

## Bölüm 5 — Teslim kalemleri

| # | Kalem | Durum | Sahip | Not |
|---|---|---|---|---|
| 1 | Rapor PDF (≤25 sayfa, Bölüm 6 başlıkları) | ⏳ | Furkan | İskelet hazır; PDF'e çevrilince sayfa sayısı kontrol |
| 2 | Sunum PDF | ⏳ | Herkes | `sunum/BSM461_Proje_1A_B221210068_sunum.pdf` (teslim adıyla, 11 Ara); akış slaydı (4) dolu |
| 3 | Katkı beyanı (raporun son sayfası + SABIS, üç onay) | ⏳ | Herkes | Şablon raporda (Bölüm 13) |
| 4 | Kod + README (sıfırdan çalışır) | ⏳ | Herkes | Temiz klonla ön deneme geçti (hatalar düzeltildi, Adım 17); resmî deneme kodu en az yazan üyede |
| 5 | `kanit/` (ortam.png, senaryo.txt, spark-ui, explain, olcumler.csv, kirilma-deneyi.*) | ⏳ | Herkes | Var: ortam.png, senaryo.txt, spark-ui-*.png, explain-*.txt, kirilma-deneyi-{bellek,gec05,s3-*}.txt, olcumler.csv (adım 4–12, 14). Eksik: Adım 11 akış koşuları (kart-15, gec-30, yeniden başlatma) ve Kafka durdurma kanıtı (Ozan) |
| 6 | Teslim etiketi `teslim` + commit kimliği kapakta | ❌ | Herkes | 11 Aralık 23.59'dan önce |
| 7 | Dosya adları şube doğru yazılmış | ⏳ | Herkes | Şube **1A** (ekip kararı 10 Aralık, Ozan): dosya adı `BSM461_Proje_1A_B221210068.pdf`, repo adı değişmiyor; ✅ |

## Ek: Z bileşenlerine göre kritik boşluklar (puan ağırlığı)

| Bileşen (puan) | Boşluk |
|---|---|
| Z11 (20) | Denendi: bellek (Furkan), geç veri %50 (Furkan), S3 durdurma (Reyhan). Kalan: Kafka durdurma, tepe yük (Ozan) |
| Z8 (10) | Watermark deneyi gerçek koşuları, yeniden başlatma, konu bölüm sayısı, teslim garantisi |
| Z0 (8) | Şema ✅ ve garanti tablosu ✅ (Reyhan); Kafka ③ hücreleri Ozan'ın deneyini bekliyor, üç üye onayı toplantıda |
| Z10 (7) | `a6_kirli.py` ✅ (grafikler ✅); 20 mesaj KVKK örneği ✅ |
| — | Z6 servis deposu ✅, Z9 pano ✅ (Reyhan), Z7 Delta deneyleri ✅. Z11 not: `a6_kirli.py` `--driver-memory 2g` ister (1 GB'de OutOfMemory), Tablo 23 satır 5'e işlendi; günlük `kanit/kirilma-deneyi-bellek.txt` ✅ |
| Z12 + rapor/kod (5) | YZ beyanının üç üye için doldurulması, README sıfırdan testi |

## Kapanış sırası önerisi (Perşembe–Cuma)
1. Perşembe 09.00–13.00: Reyhan Adım 8 (bitti), Adım 10 (Delta). Furkan: grafikler, `a6_kirli.py`, bu rapordaki Z10/Z1 boşlukları.
2. Perşembe 13.30–17.30: Adım 11 koşuları ve Z11 deneyleri (`analiz/adim11-komutlar.md`, `analiz/z11-gec05-komutlar.md`).
3. Cuma sabah: (Z0, Z6, Z9 ✅) rapor birleştirme; öğleden sonra sıfırdan çalıştırma testi; akşam etiket + SABIS.
