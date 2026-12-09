# Adım 8 · Z5 — `explain()` yorumu

Planlar: `kanit/explain-1.txt` (T1), `kanit/explain-2.txt` (T2), çalıştıktan sonraki son planlar
`kanit/explain-2-once-son-plan.txt` ve `kanit/explain-2-sonra-son-plan.txt`. Planlar aşağıdan yukarı okunur.
Ortam: `spark.sql.shuffle.partitions=8`, AQE açık, `autoBroadcastJoinThreshold` = 10 MB (varsayılan).

## T1 — bölge × günün saati (`explain-1.txt`)

| Düğüm | Ne | Neden orada |
|---|---|---|
| Scan parquet (1) | Delta tablosu (14 dosya, gün başına 1) | `ReadSchema` 7 sütundan 5'ini okur: `nem` ve `tarih` okunmaz. Bu sütun seçimidir (projection pushdown). JSON'da her satırın tamamı okunmak zorunda kalırdı |
| Scan csv (3) + Filter (4) | `sensorler.csv`, 200 satır | `PushedFilters: [IsNotNull(sensor_id)]`: birleştirme anahtarı boş olan satır zaten eşleşemez, okuyucuya itildi |
| BroadcastExchange (6) | boyut tablosu her yürütücüye kopyalanır | Tablo 6,3 KiB, eşik 10 MB'ın çok altında. Spark kendisi broadcast seçti |
| BroadcastHashJoin LeftOuter (7) | olay ↔ sensör | `left`: sensorler.csv'de olmayan sensörün olayı kaybolmasın. Broadcast sayesinde büyük taraf (2,99 milyon satır) **hiç karıştırılmaz** |
| HashAggregate (9) | `partial_count`, `partial_avg` | Her görev kendi payını önceden toplar (MapReduce'taki combiner). Ağdan satır değil ara toplamlar geçer |
| **Exchange (10)** `hashpartitioning(bolge, saat, 8)` | 1. shuffle | `groupBy("bolge","saat")`: aynı (bölge, saat) çiftinin ara toplamları farklı görevlerde. Doğru sonuç için aynı yerde birleşmeleri gerekir. Önceki ön-toplama sayesinde yalnızca 7 bölge × 24 saat × 14 görev kadar satır taşınır |
| HashAggregate (11) | son `count`, `avg` | |
| **Exchange (12)** `rangepartitioning(bolge, saat, 8)` | 2. shuffle | `orderBy`: bütün sonucu sıralamak için değerler aralıklara bölünür. Sonuç 168 satır, maliyeti önemsiz |

## T2 — sensör başına anomali sıklığı (`explain-2.txt`)

| Düğüm | Ne | Neden orada |
|---|---|---|
| Scan parquet (1) ve (6) | Aynı Delta tablosu **iki kez** okunur | Biri sensör istatistikleri (ortalama, standart sapma) için, biri olayları işaretlemek için. `PushedFilters: [IsNotNull(sensor_id)]` (iç birleştirme boş anahtarı eşleştirmez) · `ReadSchema` yalnızca `sensor_id, sicaklik, titresim` |
| HashAggregate (9) → **Exchange (10)** `hashpartitioning(sensor_id, 8)` → HashAggregate (11) | 1. shuffle | `groupBy("sensor_id")` ile sensör istatistikleri. Ön-toplama sayesinde 200 sensör × görev sayısı kadar ara satır taşınır |
| **Exchange (4)** `hashpartitioning(sensor_id, 8)` + Sort (5), Sort (12) | 2. shuffle, **pahalı olan** | İlk planda Spark istatistik tablosunun boyutunu bilmez, çünkü o bir toplulaştırmanın sonucu. Bu yüzden **SortMergeJoin (13)** seçer: iki tarafı da `sensor_id`'ye göre karıştırıp sıralar. Bu, 2,99 milyon olayın tamamının ağdan geçmesi demek |
| BroadcastHashJoin (21) | sonuç ↔ `sensorler.csv` | 200 satırlık sonuç 200 satırlık boyut tablosuyla birleşir: broadcast |
| **Exchange (23)** `rangepartitioning(anomali_orani DESC, 8)` | 3. shuffle | `orderBy`: 200 satır, önemsiz |

**Çalıştıktan sonra ne oldu (AQE):** `explain-2-once-son-plan.txt`'teki `Final Plan` bölümünde SortMergeJoin yerine
**BroadcastHashJoin** var. AQE, istatistik tarafı hesaplandıktan sonra onun küçük olduğunu görüp birleştirmeyi çevirdi.
Ama büyük tarafın `Exchange hashpartitioning(sensor_id)` adımı o sırada **zaten çalışmıştı**. Shuffle maliyeti ödendi.

## Performans kararı: `broadcast(istat)` (`kanit/a8-performans.txt`)

İstatistik tablosuna baştan `F.broadcast(...)` ipucu verildi. Büyük taraf birleştirmeden önce hiç karıştırılmıyor,
sonraki `groupBy("sensor_id")` için yalnızca ön-toplanmış ara sonuçlar taşınıyor.

| Ölçüm (3 kez dönüşümlü, ısınma sonrası, ortanca) | Önce | Sonra |
|---|---|---|
| Shuffle'a yazılan veri | **39,4 MiB** | **0,2 MiB** |
| Süre | 1,35 s | 0,92 s |

Sonuçlar iki sürümde birebir aynı. Süre kazancı betiğin üç ayrı çalıştırmasında **%9–32** arasında değişti
(`olcumler.csv`). Bu veri boyunda süre oynak. Kararın tutarlı kanıtı, ağdan geçen verinin yaklaşık 200 kat azalması.
Gerçek ölçekte (karttaki 60.000 olay/s, 1095 gün) shuffle edilen veri olay sayısıyla doğrusal büyür, broadcast
edilen istatistik tablosu ise sensör sayısıyla (200) sabit kalır. Kararın değeri büyük veride artar.

**Alternatif ve neden seçilmedi:** `spark.sql.shuffle.partitions` ayarı. Kitte zaten 8'e düşürülmüş (varsayılan 200).
Shuffle'ı küçültür ama ortadan kaldırmaz. Broadcast, shuffle'ı kaynağında kaldırıyor.

## Spark UI (`kanit/spark-ui-*.png`)

- `spark-ui-asamalar.png`: 50 tamamlanmış, 40 atlanmış aşama. Atlananlar, `persist()` ve yeniden kullanılan shuffle
  çıktıları yüzünden yeniden hesaplanmayan aşamalar.
- `spark-ui-asama3-gorev-dagilimi.png`: 3. aşama (`dropDuplicates` için okuma ve shuffle). 16 görev, giriş 411,5 MiB,
  shuffle'a 94,7 MiB yazıldı. Görev süreleri: en kısa 1 s, %25 / ortanca / %75 / en uzun 4 s. **Çarpıklık yok.** Tek kısa
  görev, 128 MB'lık bölünmeden artan küçük son parça (1,2 MiB); diğer görevlerin girişi 29,2 MiB (213.064–213.084 kayıt).
- `spark-ui-t1-sql.png`: T1'in SQL planı. Parquet taraması 14 dosya, 30,2 MiB, 2.992.700 satır. CSV taraması 1 dosya, 200 satır.
