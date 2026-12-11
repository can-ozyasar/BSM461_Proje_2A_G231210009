---
title: "BSM 461 Büyük Veriye Giriş — Dönem Projesi Raporu"
subtitle: "Şablon 3 · IoT sensör telemetrisi ve anomali"
lang: tr
---

# 1. Kapak

| | |
|---|---|
| Ders | BSM 461 Büyük Veriye Giriş · 2026-2027 Güz |
| Grup kodu | **G231210009** |
| Şube | 2A |
| Üyeler | ‹Ad Soyad – öğrenci no› · ‹Ad Soyad – öğrenci no› · ‹Ad Soyad – öğrenci no› |
| Şablon | 3 — IoT sensör telemetrisi ve anomali (`--sablon iot`, Kafka konusu `sensorler`) |
| Depo | ‹https://github.com/KULLANICI/BSM461_Proje_2A_G231210009› |
| Teslim commit'i | ‹`git rev-parse teslim` çıktısı› |
| Ölçüm donanımı | 12 çekirdek, 1.9 GB RAM (kapsayıcının gördüğü) — bütün süreler bu makinede, Docker içinde ölçüldü |

**Senaryo kartı** (`kanit/senaryo.txt`):

```
SENARYO KARTI · grup G231210009 · şablon iot
────────────────────────────────────────────────────────────────
Sistem             bir sensör ağı
Ortalama hız       saniyede 60.000 ölçüm
Tepe yük           en yoğun saatte ortalamanın 2 katı
Uyarı süresi       akış sorusunun cevabı en geç 120 saniyede çıkmalı
Geç veri           olayların %15'i en fazla 2 dakika geç gelir
Kayıp sınırı       sayıma girmeyen (geç kalıp atılan): hiçbir olay kaybolmamalı
Saklama            ham veri 30 gün saklanır
Servis sorgusu     p99 en fazla 200 ms
────────────────────────────────────────────────────────────────
Bu kart sizin sisteminizin GERÇEK koşullarıdır. Ölçek (Z1), Kafka bölüm sayısı ve watermark (Z8),
servis deposu (Z6) kararlarınızı bu sayılara dayandırın. Kitteki veri bu sistemin bilgisayarınıza
sığacak kadar küçültülmüş bir örneğidir: hızı --hiz ile siz seçersiniz; geç veri oranı ve gecikmesi
bu karttaki gibidir. Koşullar birbiriyle çelişebilir — hangisinden ödün verdiğinizi gerekçelendirin.
```

# 2. Özet

**Sorularımız.**

- **A1 — akış, eşik:** Hangi sensör son 10 dakikada normalin dışına çıktı? (10 dk'lık kayan pencerede titreşimi 1,0 g'yi aşan ölçümlerin oranı ≥ %5 ve en az 3 ayrı ölçüm; sağlıklı sensörde bu oran ≈ %0,3.) Kartın sınırı: cevap en geç 120 s'de çıkmalı.
- **A2 — akış, eğilim:** Bölgelerin dakikalık ortalama sıcaklığı ve olay sayısı nasıl seyrediyor? Kartın sınırı: hiçbir olay kaybolmamalı.
- **T1 — toplu, eğilim:** Bölgelerin günün saatine göre sıcaklık deseni nasıl?
- **T2 — toplu, sıralama:** Hangi sensörler en çok veri kaybediyor, anomaliler hangi model ve saatte yoğunlaşıyor?

**Ne kurduk.** Kafka 4.0 (KRaft) → Spark 3.5 Structured Streaming → Delta Lake (S3) ve MongoDB; yanında S3 (SeaweedFS) üzerinde JSON → temizleme → Delta toplu hattı, MongoDB servis deposu ve ondan beslenen pano. Hattın tamamı `./calistir.sh hepsi` ile sıfırdan kurulup ölçülür.

**En önemli üç bulgu.**

1. Anomalilerin %34'i TX-200 modelinde ve en yoğun saat 14:00 (524 olay). 15 sensör ortancadan %10'dan fazla veri kaybediyor; en kötüsü sensor-117 (%30.6).
2. Bütün bölgelerde sıcaklık saat 15:00 civarında en yüksek, 03:00 civarında en düşük; günlük salınım her bölgede ≈ 8.0 °C. En sıcak bölge Güneydoğu (31.5 °C), en serin Doğu Anadolu (12.1 °C). Kart "hiçbir olay kaybolmamalı" dediği halde verideki sensörlerin bir kısmı düzenli olarak susuyor ya da mesaj kaybediyor: veri kaybı hattın değil kaynağın sorunu ve ancak toplu sayımla görülüyor.
3. Watermark'ı kartın geç veri sınırına (2 dk) göre 2 dk 30 sn seçince geç verinin %30'a çıktığı denemede bile kapanan pencerelerde sayıma girmeyen olay **0** oldu; 30 sn'lik watermark ile aynı koşulda **3.583** olay (%24.23) kayboldu.
   Akış işi yarıda öldürülüp yeniden başlatıldığında kayıp **0**, çift yazılan pencere **0** oldu: checkpoint + Delta'nın atomik commit'i hattı tam bir kez yapıyor.

# 3. Mimari (Z0)

![Şekil 0 · Doldurulmuş omurga şeması](../kanit/mimari.png)

Toplu işin aşamaları ve shuffle okları (H05/H06): `Scan Delta` → `Filter (titresim > 1,0)` → `BroadcastHashJoin (sensorler.csv)` → `HashAggregate partial` ⟶ **Exchange 1** hashpartitioning(model, tr_saat) ⟶ `HashAggregate` ⟶ **Exchange 2** rangepartitioning(anomali) ⟶ `Sort`. Broadcast sayesinde join için shuffle yoktur; ağdan yalnızca ön-sayımlar geçer.

**Tablo 1 · Garanti tablosu** (kit → üretim)

| Ok | ① Kaç kopya? | ② Sıra garantisi? | ③ Ağ bölünürse ne olur? |
|---|---|---|---|
| Sensör → Toplama (üretici) | 1; sensörde tampon yok (kit) → üretimde uçta disk tamponu + yeniden deneme | Yalnızca tek sensörün kendi saatine göre; saatler kayabilir (H03) | Olay ya kaybolur ya yeniden denenip tekrar gelir → alıcı idempotent olmalı (dedup) |
| Toplama → Kafka | Kit: **RF=1, tek broker**. Üretim: 3 broker, RF=3, `min.insync.replicas=2`, `acks=all` | Yalnızca **bölüm içinde**; anahtar `sensor_id` olduğu için bir sensörün olayları sıralı | Üretim: ISR < 2 ise yazma reddedilir (C tarafı); üretici `delivery.timeout.ms` boyunca yeniden dener. Kit: broker gidince yazılamaz (Bölüm 11 deneyi) |
| Kafka → Spark akış | Ofsetler checkpoint'te (S3; kitte 1 kopya) | Bölüm içinde; ama pencereler **olay zamanına** göre — gelişi sırası sonucu değiştirmez | İş durur; bağlantı gelince checkpoint'teki ofsetten devam eder (en az bir kez okuma) |
| Spark akış → Delta (S3) | Kit: SeaweedFS tek düğüm. Üretim: S3 (11 dokuz dayanıklılık, AZ'ler arası) | Yok (tablo) | Yazma başarısız → aynı mikro-yığın yeniden denenir; Delta yığın kimliğini tanıdığı için iki kez yazılmaz (**tam bir kez**) |
| Spark akış (A1) → MongoDB | Kit: tek `mongod`. Üretim: 3 üyeli replica set, `w: "majority"` | Yok; belge düzeyinde atomik | Azınlıkta kalan birincil iner, yazma durur (C); `_id` = sensör\|pencere ile upsert olduğu için yeniden deneme güvenli |
| Ham S3 → Spark toplu | Kit 1 kopya; üretim 3 kopya ya da erasure coding | Yok (tarama) | İş hata verir; dönüşümler belirlenimci (rastgele/saat yok) → aynen yeniden çalıştırılır |
| Spark toplu → Delta `tablolar/iot` | Kit 1; üretim S3 | Yok | Commit (`_delta_log/N.json`) atomik tek PUT: yarım yazma görünmez (Bölüm 5.3 deneyi) |
| Delta → MongoDB (servis) | Kit 1; üretim replica set | Yok | Yükleme `_id` ile upsert → iki kez çalışsa da aynı sonuç |
| MongoDB → Pano | Okuma | — | Pano son başarılı okumayı gösterir (A: eski veri); ikincilden okuma eski veri döndürebilir |

**Kitin tek bilgisayar sadeleştirmeleri:** tek Kafka düğümü ve RF=1 (üretimde 3), tek S3 düğümü (üretimde çok AZ'li nesne deposu), Spark `local[*]` (sürücü ve yürütücüler aynı süreçte; üretimde küme), MongoDB tek düğüm (üretimde replica set), güvenlik kapalı (üretimde TLS + kimlik doğrulama + ağ yalıtımı), checkpoint ile çıktı aynı S3'te (üretimde de S3 ama çok kopyalı).

# 4. Ölçek ve eşik kararı (Z1)

**Tablo · Zarf arkası hacim hesabı** (otomatik: is/a1_tani.py; GB = 10^9 bayt)

| Büyüklük | Değer | Kaynak |
|---|---|---|
| Ortalama hız | 60.000 olay/s | senaryo kartı |
| Tepe yük | 120.000 olay/s (2×) | senaryo kartı |
| Olay başına bayt (JSON) | 142,8 B | ölçüldü: 3.000.000 satır (s3://ham/iot/) |
| Günlük olay | 5.184.000.000 | hız × 86.400 |
| Günlük ham JSON | 740,5 GB | günlük olay × bayt |
| 30 gün saklanan ham JSON (1 kopya) | 22,2 TB | × saklama süresi |
| Aynısı 3 kopyayla (üretim) | 66,6 TB | × 3 |
| Tepe giriş bant genişliği | 17,1 MB/s | tepe × bayt |
| 10× veri (30 gün, 1 kopya) | 222,1 TB | |
| 100× veri (30 gün, 1 kopya) | 2.221,5 TB | |

- Olay başına bayt, 3.000.000 satırlık verimizden ölçüldü: **142,8 B**. Parquet (zstd) ile ham JSON'a göre **11,8 kat** küçülüyor (Bölüm 5) → 30 günlük ham JSON 22,2 TB yerine Parquet olarak ≈ **1,9 TB** (3 kopyayla 5,7 TB).
- **Ortalamaya değil tepeye göre** planlıyoruz: kart "hiçbir olay kaybolmamalı" diyor; tepe saatte (120.000 olay/s, 17,1 MB/s) yetişemeyen bir hat ya gecikir ya da (Kafka saklama süresi dolarsa) veri kaybeder.
- **Eşik tablosu (H01):** 30 günde 22,2 TB ham veri "birkaç TB'den büyük ve sürekli büyüyor" satırına düşüyor → **dağıtık** depolama ve işleme gerekli. Tek makinede ilk tıkanan: disk (günde 740 GB yazmak) ve tek Kafka broker'ının ağ/disk kapasitesi; bant genişliği (17,1 MB/s) tek başına sorun değil.
- **10 kat** (222,1 TB): Kafka bölüm sayısı ve broker sayısı artar (bölüm sayısı baştan büyük seçilmeli, Bölüm 8), ham veri yalnızca Parquet olarak tutulur, sıcak/soğuk katman ayrımı. **100 kat** (2.221,5 TB): ham JSON hiç saklanmaz (Kafka'dan doğrudan Parquet/Delta), saklama süresi kısaltılır ya da eski veri özetlenip (downsampling) ayrıntı atılır; akışta sensörden önce uçta (edge) ön-toplama düşünülür.

# 5. Depolama: biçim, nesne deposu, tablo biçimi (Z2, Z4, Z7)

## 5.1 Dosya biçimi (Z2)

**Tablo 2 · JSON ve Parquet** (3 milyon olay, 14 gün; sorgu = titreşim > 1,0 olan olayları bölgeye göre say + ortalama sıcaklık; ısınma turu ayrı, 3 tekrarın ortancası)

| Biçim | Boyut (MB) | Oran | Yazma (s) | Sorgu (s) |
|---|---|---|---|---|
| JSON (ham) | 430,7 | 1 | — | 4,92 |
| Parquet + snappy | 42,2 | 10,2× | 30,6 | 2,02 |
| Parquet + zstd | 36,6 | 11,8× | 34,6 | 1,38 |
| Parquet + gzip | 36,5 | 11,8× | 27,2 | 1,38 |

Yazma süresine JSON'u okuma ve dönüştürme dahildir. **Karar: Parquet + zstd.** gzip ile aynı boyutta, yazması daha hızlı ve sorgusu en az onun kadar hızlı; snappy'den belirgin küçük. Ham JSON'u Spark'a şemasını tahmin ettirerek okumak 20,8 s, şemayı elle verince 3,6 s sürdü (çıkarım veriyi bir kez fazladan okuyor) — bütün işlerimiz elle şema kullanıyor.

**Projection ve predicate pushdown** (`kanit/explain-1.txt`): `ReadSchema: struct<sensor_id,olay_zamani,titresim>` — 7 sütundan yalnızca 3'ü okunuyor; `PushedFilters: [IsNotNull(titresim), GreaterThan(titresim,1.0), IsNotNull(sensor_id)]` — filtre Parquet okuyucusuna inmiş. Aynı Parquet'i bütün sütunlarıyla taramak 30,51 s, 3 sütunla 16,49 s sürdü. Not: `titresim` sıralı yazılmadığı için row group min/max aralıkları geniş; filtre aşağı itilse de blok atlama sınırlı kalır (H02).

## 5.2 Nesne deposu ve dosya düzeni (Z4)

**Tablo 3 · S3 düzeni** (zstd; tek gün sorgusu, 3 tekrarın ortancası)

| Düzen | Dosya | Ort. dosya (MB) | Tek gün sorgusu (s) |
|---|---|---|---|
| Bölümsüz (`to_date(olay_zamani) = …`) | 5 | 7,1 | 0,70 |
| `partitionBy("tarih")` | 14 | 2,6 | 0,43 |
| `repartition("tarih").partitionBy("tarih")` | 14 | 2,6 | 0,45 |

**Karar:** `s3://tablolar/iot/tarih=YYYY-MM-DD/` — en sık süzgeç tarih (günlük raporlar, son N gün); düşük kardinalite (gün başına 1 klasör). `sensor_id` ile bölümleseydik 200 × 14 = 2.800 küçük dosya oluşurdu. Bölüm budamanın çalıştığı `kanit/explain-0-bolum-budama.txt`'de `PartitionFilters: [isnotnull(tarih), (tarih = …)]` satırında görülüyor. Son Delta tablomuz 14 dosya, ortalama 2,4 MB: üretim hedefi (128 MB – 1 GB) altında, çünkü kit verisi gerçek hacmin çok küçük bir örneği; gerçek ölçekte günde 740 GB JSON gelir ve tarih bölümü içinde çok sayıda ~256 MB dosya yazılır (Delta `OPTIMIZE` ile sıkıştırma).

**HDFS yerine nesne deposunun bedeli:** S3'te klasör yok, `LIST` 1.000'lik sayfalarla sıralı ilerler — milyonlarca küçük dosya listelemeyi yavaşlatır; ayrıca **atomik rename yok**: Spark'ın "geçici klasöre yaz → yeniden adlandır" sözleşmesi S3'te kopyala+sil'e dönüşür ve yarıda kesilirse okuyucu eksik veriyi hata almadan okur. Çözümümüz Delta Lake (aşağıda).

## 5.3 Tablo biçimi (Z7)

- Toplu çıktı Delta tablosu: `s3://tablolar/iot`. **İkinci yazma = düzeltme:** fiziksel olarak imkânsız sıcaklıklar (> 70 °C) silinmedi, `supheli = true` olarak işaretlendi (`UPDATE`, sürüm 2); bunun için önce `mergeSchema` ile yeni sütun eklendi.
- **Zaman yolculuğu:** yeni sürümde 216 şüpheli kayıt; `versionAsOf 1` ile okunan eski sürümde 0. Geçmiş: `kanit/delta-history.txt`.
- **Yarıda kesme deneyi** (`deneyler/kesme_deneyi.sh`, 12 milyon satırlık üzerine yazma 25. saniyede `kill -9`):

```
=== delta: ilk tam sürüm yazılıyor ===
YAZMA BAŞLADI delta 12:43:01
YAZMA BİTTİ delta 12:43:38
OKUMA SONUCU delta: 3.000.000 satır
=== delta: üzerine yazma başlıyor, 25 s sonra süreç öldürülecek ===
15:44:36 yazma SÜRERKEN süreç öldürüldü
YAZMA BAŞLADI delta 12:44:22
=== delta: kesmeden sonra okuma ===
OKUMA SONUCU delta: 3.000.000 satır

=== parquet: ilk tam sürüm yazılıyor ===
YAZMA BAŞLADI parquet 12:45:13
YAZMA BİTTİ parquet 12:45:55
OKUMA SONUCU parquet: 3.000.000 satır
=== parquet: üzerine yazma başlıyor, 25 s sonra süreç öldürülecek ===
YAZMA BAŞLADI parquet 12:46:33
15:46:48 yazma SÜRERKEN süreç öldürüldü
=== parquet: kesmeden sonra okuma ===
OKUMA SONUCU parquet: 3.000.000 satır

Delta günlüğü:
iot_kesme/ altında 66 nesne; 1 commit dosyası
kesme_parquet/ altında 65 nesne
```

Delta tablosu kesmeden sonra eski sürümü eksiksiz okudu: diskte sahipsiz yeni Parquet dosyaları kaldı, ama `_delta_log`'da commit olmadığı için tablo onları görmüyor. Çıplak Parquet klasörü ise `overwrite` başında eski dosyaları sildiği için okunamaz hâle geldi (`UNABLE_TO_INFER_SCHEMA`). **Tablo biçimi olmasaydı** gece çalışan toplu işin yarıda kalması sabah raporunu ya hata ile ya da (daha kötüsü) sessizce eksik veriyle üretirdi; ayrıca yanlış tipli bir `append` tabloyu günler sonra okunamaz yapardı (Delta şema denetimi bunu yazma anında reddeder).

# 6. Bölümleme, çoğaltma, tutarlılık (Z3)

**Tablo 4 · Aday anahtarlar** (8 bölüme `hash mod 8`; H03 eşiği: en dolu ÷ ortalama > 1,5 ise sıcak nokta)

| Anahtar | Farklı değer | En büyük anahtarın payı | En dolu ÷ ortalama |
|---|---|---|---|
| sensor_id | 200 | %0,53 | 1,33 |
| bolge | 7 | %14,57 | 3,43 |
| tarih | 14 | %7,14 | 2,29 |
| saat | 24 | %4,20 | 1,66 |

- **IoT'de sıcak nokta tek bir anahtarın büyüklüğünden değil, az kardinaliteden doğuyor:** `bolge` yalnızca 7 değer alıyor; 8 bölümden en az biri boş kalıyor ve hash çakışmaları en dolu bölümü ortalamanın 3,43 katına çıkarıyor. `sensor_id` (200 değer, en büyük pay %0,53) dengeli → **Kafka anahtarı ve akış gruplaması sensor_id**, S3 bölümlemesi `tarih` (sorguya göre; Bölüm 5.2).
- **Tuzlama** (bölgeye göre toplama için): anahtar `bolge#(hash(sensor_id) mod 8)` yapınca oran 3,43 → 1,62. Süre ise 2,25 s → 3,68 s (3 tekrarın ortancası): 3 milyon satırda ikinci birleştirme aşamasının sabit maliyeti kazancı yutuyor. Gerçek ölçekte (günde 5,2 milyar olay) en yavaş görev saatler sürerken tuzlama paralelliği 7'den 8'e değil 56'ya çıkarır; bu yüzden kararı "küçük veride gerekmez, ölçekte gerekir" diye veriyoruz.
- **İdempotentlik:** toplu veride birebir tekrar eden **5.995** olay var; ayıklanmasa sayımlar %0,20 şişerdi. Tekrar anahtarı olarak `(sensor_id, olay_zamani)` yetmiyor: **31** olay aynı sensörden aynı milisaniyede gelen *farklı* ölçüm — bunları silmek gerçek veri kaybı olurdu. Bu yüzden toplu ve akış hattında bütün alanlarla `dropDuplicates` kullanıyoruz.
- **Çoğaltma:** Kafka kitte 1 → üretimde 3 (`min.insync.replicas=2`: bir broker kaybında yazma sürer, iki kayıpta durur); S3 kitte 1 → üretimde AZ'ler arası; MongoDB kitte 1 → üretimde 3 üyeli replica set (tek sayı: 3 üye 1 arızaya dayanır, 4 üye de yalnızca 1'e).
- **Tutarlılık:** ağ bölünmesinde **C tarafındayız** (Kafka `acks=all` + `min.insync.replicas=2`, MongoDB `w: majority`): kart "hiçbir olay kaybolmamalı" dediği için kabul edilmiş ama kaybolabilecek bir yazma yerine yazmayı reddedip üreticide yeniden denemeyi seçiyoruz. Bölünme yokken gecikme yerine tutarlılık (majority yazma) → **PACELC: PC/EC**. Pano okumaları ise ikincilden yapılabilir (PA/EL; birkaç saniye eski veri pano için kabul edilebilir).

# 7. Toplu hat (Z5)

**İş:** `is/toplu_is.py` — ham JSON (elle şema) → temizleme (karantina, düzeltme, tekrar ayıklama) → Delta `tablolar/iot` (tarih bölümlü) → `sensorler.csv` ile join → T1 ve T2 → Delta sonuç tabloları + `kanit/sonuc_*.csv`. Temizleme + yazma 48,2 s.

**Map / shuffle / reduce:** okuma, filtre, sütun seçimi ve broadcast join "map" tarafında, her bölüm kendi içinde yapılır; `groupBy(model, tr_saat)` aynı anahtarın satırlarını bir araya getirmek zorunda olduğu için shuffle kaçınılmaz.

**explain() yorumu** (`kanit/explain-1.txt`, T2 anomali sorgusu; plan aşağıdan yukarı okunur):

- `Scan parquet (1)` — Delta'nın dosya listesi (`PreparedDeltaFileIndex`); `PushedFilters` titreşim filtresini okuyucuya itmiş, `ReadSchema` 3 sütun.
- `BroadcastExchange (6)` + `BroadcastHashJoin (7)` — 200 satırlık `sensorler.csv` her yürütücüye kopyalanıyor; büyük taraf **hiç shuffle edilmiyor**.
- `HashAggregate (9)` — her bölüm kendi payını ön-sayıyor (`partial_count`, MapReduce'taki combiner).
- `Exchange (10)` — `hashpartitioning(model, tr_saat)`: `groupBy` yüzünden; aynı (model, saat) satırlarının aynı yerde toplanması gerekiyor. Ön-sayım sayesinde ağdan satırlar değil ara sayılar geçiyor.
- `Exchange (12)` — `rangepartitioning(anomali DESC)`: `orderBy` yüzünden.

**Tablo 5 · Performans kararı: broadcast ↔ sort-merge join** (AQE kapalı; her tur sorgu sıfırdan kuruluyor; ısınma ayrı)

| Sorgu | Sort-merge (`autoBroadcastJoinThreshold=-1`) | Broadcast (10 MB) |
|---|---|---|
| T2 anomali (filtreli; 5 tekrar ortanca) | 2,25 s | 2,43 s |
| Filtresiz join + model ortalaması (3 tekrar) | 3,18 s | 1,99 s |

Sort-merge planında iki ek `Exchange` var (`kanit/explain-join-sortmerge.txt`): büyük tablo da `sensor_id`'ye göre shuffle ediliyor. **Karar: broadcast** — boyut tablosu 200 satır, her makinenin belleğine sığıyor; kazanç büyük taraf büyüdükçe artar (filtresiz join'de fark daha büyük). Sınır: boyut tablosu yürütücü belleğine sığmayacak kadar büyürse (Bölüm 11) sort-merge'e dönülür.

**Spark UI:** `kanit/spark-ui-asamalar.png` ve `kanit/spark-ui-gorevler.png` — ‹`docker compose exec spark spark-submit is/toplu_is.py --bekle 300` çalışırken http://localhost:4040 → Stages ve bir aşamanın Task süre dağılımı; ekran görüntülerini ekleyin›.

# 8. Akış hattı (Z8)

**Konu tasarımı.** Konu `sensorler`, anahtar `sensor_id`. Bölüm sayısını darboğaz olan halkanın ölçülen kapasitesine göre hesapladık (`kanit/kirilma-deneyi-tepe.txt`, Bölüm 11.3):

| Halka | Ölçülen kapasite (kit) | Kaynak |
|---|---|---|
| Kafka, tek bölüm, üretici (`acks=all`) | 111.204 kayıt/s | `kafka-producer-perf-test`, 143 B |
| Kafka, tek bölüm, tüketici | 308.404 kayıt/s | `kafka-consumer-perf-test` |
| Spark akış işi (12 çekirdek, iki sorgu birlikte) | en fazla 1.492 olay/s | `processedRowsPerSecond`, 6.000 olay/s yükte |

Kafka'nın tek bölümü tepe yükün (120.000 olay/s) 2,6 katını taşıyor; darboğaz **tüketici tarafındaki işleme**: çekirdek başına ≈ 124 olay/s → tepe için ≈ 965 paralel görev gerekir. Bir bölümü bir görev okuduğu için **üretimde 48 bölüm** (hesaplanan ≈ 965 + pay; 48'in bölenleri 2, 3, 4, 6, 8, 12, 16, 24 yürütücü sayısını esnek bırakır). Bölüm sayısı sonradan azaltılamaz, artırınca `murmur2(anahtar) mod N` değiştiği için anahtarların çoğu başka bölüme gider ve geçişte sıra bozulur — bu yüzden baştan pay bırakıyoruz. Kitte 12 çekirdek olduğu için deneylerde **12 bölüm** kullandık (`deneyler/ortak.sh`, `BOLUM=12`). **Sıra garantisi** yalnızca bölüm içinde → yalnızca *bir sensörün* olayları için geçerli; sensörler arası sıra yok. Pencereler olay zamanına göre hesaplandığı için bu sorularımızı etkilemiyor.

**Üretici ayarları.** `acks=all` + idempotent: Kafka kopyaların hepsi yazdı demeden üretici başarılı saymaz; ağ yüzünden yeniden denemede tekrar yazmaz. Bedeli: her yazmada en yavaş ISR kopyasını beklemek (gecikme). Kart "hiçbir olay kaybolmamalı" dediği için doğru seçim bu. Sınırı: idempotentlik yalnızca aynı üretici oturumu içindir — üreticinin *bilerek* iki kez gönderdiği olayları engellemez; onları akış işi ayıklar. (Kitte RF=1 olduğu için `acks=1` ile `acks=all` aynı davranır.)

**Pencere ve watermark.**

- A2: sabit 1 dk pencere, **watermark 2 dk 30 sn** = kartın en fazla 2 dk geç verisi + 30 sn pay. Watermark bundan kısa olursa geç olaylar sayılmaz (kart kayıp istemiyor); uzun olursa kesin sonuç gecikir ve durum (state) büyür.
- Çekişme: A2'nin **kesin** sonucu pencere bitiminden ~2,5 dk sonra yazılır — kartın 120 s uyarı sınırını aşar. Uyarıyı bu yüzden A1 taşıyor: **update** kipinde her 10 sn'lik tetikte ara sonuç üretilir, bir sensör eşiği geçtiği anda (~10–20 sn) uyarı çıkar, geç gelen olaylar sonucu sonradan düzeltir. Ödün verdiğimiz: A2'nin tazeliği (kesin sonuç ~2,5 dk gecikmeli); ödün vermediğimiz: kayıp ve uyarı süresi.
- **Uyarı gecikmesi ölçümü** (`deneyler/uyari_deneyi.sh`): arızalı bir sensörün 40 ölçümü (yarısı 2,5 g) Kafka'ya basıldı; 13 kayan pencere için uyarı üretildi, en geç uyarı olay Kafka'ya ulaştıktan **11,3 s** sonra MongoDB'deydi (kart sınırı 120 s). Kanıt: `kanit/uyari-deneyi.txt`.
- Tekrarlar: A2'de watermark'lı `dropDuplicates` (bütün alanlar), A1'de `collect_set` ile *farklı* anomali ölçümü sayılıyor — tekrar eden olay anomali sayısını şişirmiyor.

**Tablo 6 · Watermark deneyi** (`deneyler/watermark_deneyi.sh`; her koşulda 50 olay/s × 360 s; yalnızca kapanmış pencereler karşılaştırılır)

| Koşul | Üretici "gönderilen" | Kafka'daki kayıt | Kafka'da tekrar | Geç gelen | Kapalı pencerelerde beklenen | Sayılan | Sayıma girmeyen |
|---|---|---|---|---|---|---|---|
| Kart (%15 geç, ≤ 2 dk) · WM 2 dk 30 sn | 17.509 | 17.547 | 38 | 2.589 | 9.648 | 9.648 | 0 (%0.00) |
| `--gec-orani 0.3` · WM 2 dk 30 sn | 17.546 | 17.581 | 35 | 5.277 | 10.386 | 10.386 | 0 (%0.00) |
| `--gec-orani 0.3` · WM 30 sn | 17.495 | 17.536 | 41 | 5.209 | 14.787 | 11.204 | 3.583 (%24.23) |

Kafka'daki kayıt sayısı üreticinin "gönderilen"inden fazla: üretici bilerek tekrarladığı olayları "gönderilen"e katmıyor. Çıktımız tekrarları ayıkladığı için *tekil* olay sayısıyla karşılaştırıyoruz. Geç oranı iki katına çıkınca bile, geç verinin üst sınırı (2 dk) değişmediği sürece seçtiğimiz watermark kaybı sıfırda tutuyor; kısa watermark ise geç olayları atıyor. Asıl risk oran değil **gecikmenin üst sınırı**: sensörler 2 dk'dan uzun koparsa (Bölüm 11) bu watermark da kaybeder.

**Yeniden başlatma deneyi ve teslim garantisi** (`deneyler/yeniden_baslatma.sh`: iş 90. saniyede `kill -9`, 45 sn kapalı, aynı checkpoint ile yeniden başlatıldı; üretici bu sürede yazmaya devam etti):

| Ölçüm | Değer |
|---|---|
| Kapalı pencerelerde beklenen tekil olay | 5.422 |
| Sayılan | 5.422 |
| Sayıma girmeyen (kayıp) | 0 |
| Aynı (pencere, bölge) iki kez yazılan | 0 |

**Teslim garantimiz: tam bir kez.** Mekanizma: (1) checkpoint — Kafka ofsetleri ve pencere durumu S3'te; iş kaldığı mikro-yığından devam ediyor (en az bir kez okuma); (2) atomik/idempotent yazma — A2'de Delta sink her yığını tek commit yazıyor ve yeniden işlenen yığını tanıyıp ikinci kez yazmıyor; A1'de `foreachBatch` içinde Delta'ya `txnAppId`/`txnVersion`, MongoDB'ye `_id` ile upsert; (3) üreticinin tekrarları dedup ile ayıklanıyor. Deneydeki sıfır kayıp ve sıfır çift yazım bunu kanıtlıyor.

# 9. Servis deposu ve pano (Z6, Z9)

**Tablo 7 · Erişim desenleri** (sınır: kart "servis sorgusu p99 ≤ 200 ms"; 1.000 sorgu, ısınma ayrı)

| # | Kim / ne | Sorgu | Sıklık | Ölçülen p50 | Ölçülen p99 |
|---|---|---|---|---|---|
| E1 | Bakım ekibi: sensör sağlık kartı | `sensor.find_one({_id})` — model, bölge + son 30 gün özeti | Saniyede onlarca | 0,45 ms | 1,19 ms |
| E2 | Bölge sorumlusu: "bugün en çok anomali veren 10 sensör" | `sensor_gunluk.find({bolge, tarih}).sort(anomali:-1).limit(10)` | Dakikada birkaç | 0,55 ms | 2,02 ms |
| E3 | Pano: son uyarılar | `uyari.find().sort(bit:-1).limit(20)` | 30 sn'de bir | 0,47 ms | 1,61 ms |

**Seçim: MongoDB.** Sorularımız anahtarla nokta okuma (E1) ve tek alanla süzülüp sıralanan küçük listeler (E2, E3); hepsi milisaniye mertebesinde cevap istiyor ve sonuçlar *önceden hesaplanmış özetler*. Analitik sorgular (T1, T2) MongoDB'de değil Spark/Delta'da çalışıyor (OLAP ↔ OLTP ayrımı). Redis E1'i karşılardı ama E2'deki ikincil indeksli sorguyu karşılamaz; Cassandra yazma ağırlıklı zaman serisi için güçlü ama bizim yazma hızımız (özet düzeyinde) düşük ve sorgular birden çok alanla süzülüyor.

**Veri modeli.** `sensor` belgesinde son 30 günün özeti **gömülü** (hep birlikte okunuyor, dizi 30 elemanla sınırlı → ortalama belge 1.445 B, 16 MiB sınırından çok uzak); sensörün *bütün ölçümleri* asla gömülmez (sınırsız büyür). `sensor_gunluk` ayrı koleksiyon, `sensor_id` ile **referans**; bileşik indeks `{bolge: 1, tarih: 1, anomali: -1}` (önce eşitlik, sonra sıralama alanı). İndeksin etkisi: plan `LIMIT → FETCH → IXSCAN` (p99 2,02 ms) ↔ indekssiz `SORT → COLLSCAN` (p99 2,78 ms). Veri küçük olduğu için ikisi de sınırın altında; ama COLLSCAN belge sayısıyla doğrusal büyür (günde 200 yeni belge, 3 yılda 219.000).

**Shard anahtarı.** `sensor_gunluk` için `{sensor_id: "hashed"}` ya da E2'yi tek parçaya yönlendirmek için `{bolge: 1, tarih: 1}`; **`tarih` ya da `_id: ObjectId` tek başına seçilmez**: monoton artan anahtar bugünün bütün yazmalarını son parçaya (maxKey) yığar, parça eklemek yazma hızını artırmaz. `bolge` tek başına da olmaz (7 değer → en fazla 7 parça, eşit değil).

**Pano (Z9, şablon 3).** `analiz/pano.py` MongoDB'den (servis deposu) okuyup 30 sn'de bir `kanit/pano.png`'yi yeniden çiziyor: son günün bölge başına anomali sayısı, en çok veri kaybeden sensörler, akış işinin son uyarıları. Kibana seçmedik: Kibana yalnızca Elasticsearch'teki veriyi gösterir; sonuçları bir de ES'e yazmak ek bir bileşen ve ek bir garanti satırı demekti.

![Şekil 3 · Pano](../kanit/pano.png)

# 10. Veri kalitesi ve bulgular (Z10)

**KVKK notu.** Verimizde kişiyi doğrudan tanımlayan alan yok: `sensor_id` bir cihaz kimliği, `bolge` 7 coğrafi bölge. Ama gerçek bir sistemde sensörün kurulduğu adres bir işletmeyi ya da evi gösterebilir ve sensör–adres eşlemesi kişisel veriye dönüşebilir. Ne yaptık: adres/konum hiç tutulmuyor, yalnızca bölge düzeyinde konum var; boyut tablosu yalnızca model ve kurulum yılı içeriyor. Üretimde sensör–müşteri eşlemesi ayrı, erişimi kısıtlı bir tabloda tutulur ve analitik tablolara girmez.

**Tablo 8 · Kirli veri ve kararlar** (3 milyon satır)

| Kusur | Kayıt | Karar | Neden |
|---|---|---|---|
| Eksik alan (anahtar hiç yok) | 3.034 | Alanına göre (aşağıda) | |
| Boş değer (`null`) | 3.009 | Alanına göre (aşağıda) | |
| `sensor_id` yok ya da boş | 1.175 | **Karantina** (`tablolar/iot_karantina`) | Olayı bir sensöre bağlayamıyoruz; silmek yerine ayırmak sayımı denetlenebilir kılar |
| `bolge` yok ya da boş | 1.251 | **Düzelt**: boyut tablosundan | Sensörün bölgesi sabit ve biliniyor |
| Tek ölçüm (sıcaklık/nem/titreşim) boş | (geri kalanı) | **Tut** | Satır, veri kaybı oranına girmeli; ortalamalar null'ı zaten atlar |
| Birebir tekrar eden olay | 5.999 | **Ayıkla** (`dropDuplicates`, bütün alanlar) | İdempotentlik; aynı anahtarlı ama farklı ölçümleri korur (Bölüm 6) |
| Sonuç | temiz 2.992.828 · karantina 1.175 · ayıklanan tekrar 5.997 | | |

**Grafikler.**

![Şekil 1](../kanit/grafik-1-bolge-saat.png)

![Şekil 2](../kanit/grafik-2-anomali-kayip.png)

# 11. Bu sistem nerede kırılır? (Z11)

**Tablo 9 · Kırılma noktaları**

| # | Kırılma noktası | Tetikleyen ne? | Belirtisi — neye bakınca görürsünüz? | Ne yaparsınız? |
|---|---|---|---|---|
| 1 | **Tek Kafka düğümü** (RF=1) | Broker ölür / yeniden başlar | Üretici `Local: Message timed out` / bağlantı hataları; akış işinde Kafka bağlantı uyarıları, yeni mikro-yığın gelmez | 3 broker, RF=3, `min.insync.replicas=2`, `acks=all`; üretici tarafında yerel tampon (*denendi: 11.1*) |
| 2 | **Nesne deposu** (tek S3 düğümü) | S3 kapanır / disk dolar | İş hata vermeden **asılı kalır**; yalnızca sürenin uzamasından anlaşılır; akış checkpoint'i yazamaz | Çok AZ'li S3; iş süre sınırı ve alarmı; Delta sayesinde yarım yazma görünmez (*denendi: 11.2*) |
| 3 | **Uzun bağlantı kopukluğu** (watermark'ı aşan geç veri) | Sensörler > 2 dk 30 sn geç gönderir | `akis_olc.py`'de "sayıma girmeyen" > 0; pencere toplamları eksik | Watermark'ı gözlenen gecikme dağılımına göre büyüt ya da geç olayları ayrı "düzeltme" tablosuna yaz ve toplu işle yeniden hesapla (Lambda tarzı) (*Bölüm 8, WM 30 sn satırı*) |
| 4 | **Tepe yük** (kaynak ve akış işi) | Kartın tepesi 120.000 olay/s | Üretici istenen hıza ulaşamıyor; Spark'ta mikro-yığın süresi > tetik aralığı, Kafka lag büyür | Paralel üreticiler, 48 bölüm, bölüm sayısı kadar yürütücü çekirdeği (*denendi: 11.3*) |
| 5 | **Kafka saklama süresi** | Akış işi 7 günden uzun kapalı kalır | Yeniden başlarken `failOnDataLoss` hatası (biz açık tuttuk; kapalı olsaydı **sessizce** atlardı) | Saklamayı en uzun duruştan uzun tut + Kafka → S3 arşivi |
| 6 | **Sıcak bölüm / az kardinaliteli anahtar** | `bolge` ile gruplama/bölümleme | Spark UI'da görev süresi Max ≫ Median; en dolu ÷ ortalama 3,43 | Tuzlama (Bölüm 6) ya da sensor_id ile ön-toplama |
| 7 | **Durum (state) büyümesi** | Uzun watermark × çok sensör × kayan pencere (her olay 10 pencereye girer) | Mikro-yığın süresi ve bellek artar, sonunda OOM | RocksDB state store, pencere/adım oranını küçültmek, watermark'ı ölçerek seçmek |
| 8 | **Broadcast edilen boyut tablosu büyür** | Sensör sayısı 200'den milyonlara çıkar | Yürütücüde OOM ya da broadcast zaman aşımı | Eşiği (10 MB) aşınca sort-merge; ya da boyut tablosunu önce süzmek |
| 9 | **Monoton shard anahtarı** (MongoDB) | `tarih`/`ObjectId` ile parçalama | Tek parça %100 yazma alır | Hashed `sensor_id` ya da bileşik anahtar |
| 10 | **Saat kayması** | Sensör saati ileri/geri | Olay "gelecekten" gelir → watermark sıçrar, gerçek olaylar geç sayılır | Kafka zamanına göre makul olmayan olay zamanlarını karantinaya al |

## 11.1 Deney: akış çalışırken Kafka düğümü 40 sn ölüyor

```
══ Kırılma 1 · tek Kafka düğümü ölür ══ (19:38:26)
Picked up JAVA_TOOL_OPTIONS: -XX:+IgnoreUnrecognizedVMOptions -XX:UseSVE=0
Created topic sensorler-kirilma.
temizlendi: kirilma
19:39:49 akış işi başladı (kirilma)
19:40:39 docker compose stop kafka
 Container bsm461-kafka Stopping 
 Container bsm461-kafka Stopped 
19:41:26 docker compose start kafka
 Container bsm461-kafka Starting 
 Container bsm461-kafka Started 
19:41:58 kafka yeniden sağlıklı
üretici gönderdi: 8773
── akış işinin durumu (çöktü mü?) ──
akış işi HÂLÂ ÇALIŞIYOR
── üreticinin günlüğü (hata satırları) ──
      1 ✓ toplam 8.773 olay
      1 → Kafka 'sensorler-kirilma' konusuna saniyede ~50 olay · geç oranı 0.15 (en fazla 2 dk) · Ctrl+C ile dur
      1 → Kafka 'sensorler-kirilma' · acks=all · idempotent=açık
      1 %6|1796920845.454|FAIL|rdkafka#producer-1| [thrd:kafka:29092/bootstrap]: kafka:29092/1: Disconnected (after 55281ms in state UP)
      1 %3|1796920894.732|FAIL|rdkafka#producer-1| [thrd:kafka:29092/bootstrap]: kafka:29092/1: Connect to ipv4#172.18.0.2:29092 failed: Connection refused (after 4ms in state CONNECT)
      1 %3|1796920888.342|FAIL|rdkafka#producer-1| [thrd:kafka:29092/bootstrap]: kafka:29092/1: Failed to resolve 'kafka:29092': Name or service not known (after 3614ms in state CONNECT, 1 identical error(s) suppressed)
      1 %3|1796920880.452|FAIL|rdkafka#producer-1| [thrd:kafka:29092/bootstrap]: kafka:29092/1: Failed to resolve 'kafka:29092': Name or service not known (after 3534ms in state CONNECT)
      1 %3|1796920874.924|FAIL|rdkafka#producer-1| [thrd:kafka:29092/bootstrap]: kafka:29092/1: Failed to resolve 'kafka:29092': Temporary failure in name resolution (after 8007ms in state CONNECT)
19:43:57 akış işi durduruldu (kirilma)
  📏 Z8 · kirilma_kafka_gonderilen_uretici: 8773 olay
  📏 Z8 · kirilma_kafka_kafka_kayit: 8794 kayıt
  📏 Z8 · kirilma_kafka_kafka_tekrar: 21 kayıt
  📏 Z8 · kirilma_kafka_gec_gelen: 1286 olay
  📏 Z8 · kirilma_kafka_kapali_pencere_beklenen: 1032 olay
  📏 Z8 · kirilma_kafka_kapali_pencere_sayilan: 1032 olay
  📏 Z8 · kirilma_kafka_sayima_girmeyen: 0 olay
  📏 Z8 · kirilma_kafka_cift_yazilan_pencere: 0 pencere
```

Kafka düşükken üretici kendi belleğinde tamponladı ve yeniden denedi; broker 40 sn içinde geri geldiği için (üreticinin `message.timeout.ms` = 300 s sınırının altında) olaylar kaybolmadı. Akış işi bağlantı uyarıları verdi, broker gelince checkpoint'teki ofsetten devam etti. Kayıp ölçümü yukarıda (`kirilma_kafka_sayima_girmeyen` = 0). **Gerçek sistemde ne olurdu?** RF=1 iken broker'ın *diski* giderse yazılmış ama tüketilmemiş olaylar kalıcı olarak kaybolur; üretici süreci de broker gelmeden çökerse tampondaki olaylar gider. Üretimde 3 broker, RF=3, `min.insync.replicas=2`.

## 11.2 Deney: toplu yazma sırasında S3 duruyor

```
══ Kırılma 2 · toplu yazma sırasında S3 120 sn durur ══ (19:45:24)
YAZMA BAŞLADI delta 16:45:48
YAZMA BİTTİ delta 16:46:42
19:47:12 docker compose stop s3
 Container bsm461-s3 Stopping 
 Container bsm461-s3 Stopped 
19:49:17 120 sn sonra iş HÂLÂ ÇALIŞIYOR (asılı), hata satırı: 0
19:49:18 docker compose start s3
 Container bsm461-s3 Starting 
 Container bsm461-s3 Started 
19:50:59 iş, S3 geldikten 100 sn sonra bitti
      1 YAZMA BİTTİ delta 16:50:57
      1 YAZMA BAŞLADI delta 16:47:11
── tablo okunabiliyor mu? (beklenen: üzerine yazma tamamlandıysa 12.000.000, değilse eski 3.000.000) ──
OKUMA SONUCU delta: 12.000.000 satır
```

**Ne gördük:** S3 kapalıyken Spark işi **hata vermedi, asılı kaldı**: S3A istemcisi bağlantıyı arka planda yeniden deniyor; ekranda ne hata ne ilerleme var. S3 geri gelince iş kaldığı yerden devam edip bitti ve tablo tutarlı okundu (Delta commit'i yalnızca bütün dosyalar yazıldıktan sonra atılıyor). **Neye bakınca görürüz:** yalnızca iş süresinin uzamasından — bu yüzden tehlikeli. **Gerçek sistemde:** iş için süre sınırı ve "beklenenden uzun süren iş" alarmı, S3A yeniden deneme/zaman aşımı ayarlarının (`fs.s3a.attempts.maximum`, `fs.s3a.connection.timeout`) bilinçli seçilmesi, çok AZ'li nesne deposu.

## 11.3 Deney: tepe yük

Akış işi açıkken üretici sırayla 50, 2.000 ve 6.000 olay/s'ye zorlandı (her biri 60 s; tetik aralığı 10 s):

| İstenen hız | Üreticinin ulaştığı | Spark'ın en yüksek işleme hızı | En uzun mikro-yığın |
|---|---|---|---|
| 50 olay/s | 48 olay/s | 75 olay/s | 20,6 s |
| 2.000 olay/s | 1.703 olay/s | 1.852 olay/s | 19,6 s |
| 6.000 olay/s | 3.778 olay/s | 1.492 olay/s | 71,0 s |

İlk kırılan halka **kaynak**: tek Python üretici süreci 6.000 olay/s isteneni 3.778 olay/s ile karşılayabildi. Spark bu yükte mikro-yığınları 10 s'lik tetikten kısa sürede bitiriyor, yani henüz geride kalmıyor; ama işleme hızı ≈ 1.492 olay/s'de, kartın tepe yükünün (120.000 olay/s) yaklaşık 80'da biri. Tepe yükte bu iş tetik süresini aşar, gecikme her yığında büyür, Kafka'da işlenmemiş olay birikir ve sonunda 120 s'lik uyarı sınırı kaçar. Düşük yükte bile yığın ~20,58 s sürüyor: bu, S3'e checkpoint ve Delta commit yazmanın sabit maliyeti — uyarı gecikmesinin alt sınırı. **Gerçek sistemde:** çok sayıda paralel üretici/ağ geçidi, 48 bölüm ve en az o kadar yürütücü çekirdeği; durum deposu için RocksDB; tüketici gecikmesi (Kafka lag) için alarm.

```
══ Kırılma 3 · tepe yük: akış işi sırayla 50, 2.000 ve 6.000 olay/s alır (tetik aralığı 10 sn) ══
Picked up JAVA_TOOL_OPTIONS: -XX:+IgnoreUnrecognizedVMOptions -XX:UseSVE=0
Created topic sensorler-tepe.
temizlendi: tepe
19:52:19 akış işi başladı (tepe)
✓ toplam 2.910 olay
üretici: istenen 50 olay/s × 60 s; geçen süre 61.0 s
── akış işinin son mikro-yığınları (50 olay/s) ──
ILERLEME {"sorgu": "A2_bolge", "yigin": 1, "satir": 486, "girdi_hizi": 48.5, "isleme_hizi": 23.6, "yigin_ms": 20581, "watermark": "1970-01-01T00:00:00.000Z"}
ILERLEME {"sorgu": "A2_bolge", "yigin": 2, "satir": 973, "girdi_hizi": 47.1, "isleme_hizi": 74.9, "yigin_ms": 12990, "watermark": "2026-12-10T16:49:59.963Z"}
ILERLEME {"sorgu": "A2_bolge", "yigin": 3, "satir": 634, "girdi_hizi": 48.8, "isleme_hizi": 59.2, "yigin_ms": 10706, "watermark": "2026-12-10T16:50:20.056Z"}
ILERLEME {"sorgu": "A2_bolge", "yigin": 4, "satir": 536, "girdi_hizi": 50.1, "isleme_hizi": 42.6, "yigin_ms": 12570, "watermark": "2026-12-10T16:50:33.094Z"}
✓ toplam 116.638 olay
üretici: istenen 2000 olay/s × 60 s; geçen süre 68.5 s
── akış işinin son mikro-yığınları (2000 olay/s) ──
ILERLEME {"sorgu": "A2_bolge", "yigin": 8, "satir": 17516, "girdi_hizi": 1751.4, "isleme_hizi": 1852.2, "yigin_ms": 9457, "watermark": "2026-12-10T16:51:19.982Z"}
ILERLEME {"sorgu": "A2_bolge", "yigin": 9, "satir": 17511, "girdi_hizi": 1751.3, "isleme_hizi": 1570.4, "yigin_ms": 11151, "watermark": "2026-12-10T16:51:29.734Z"}
ILERLEME {"sorgu": "A2_bolge", "yigin": 10, "satir": 19496, "girdi_hizi": 1747.0, "isleme_hizi": 1186.8, "yigin_ms": 16428, "watermark": "2026-12-10T16:51:39.524Z"}
ILERLEME {"sorgu": "A2_bolge", "yigin": 11, "satir": 29217, "girdi_hizi": 1778.1, "isleme_hizi": 1491.5, "yigin_ms": 19589, "watermark": "2026-12-10T16:51:50.812Z"}
✓ toplam 349.885 olay
üretici: istenen 6000 olay/s × 60 s; geçen süre 92.6 s
── akış işinin son mikro-yığınları (6000 olay/s) ──
ILERLEME {"sorgu": "A2_bolge", "yigin": 10, "satir": 19496, "girdi_hizi": 1747.0, "isleme_hizi": 1186.8, "yigin_ms": 16428, "watermark": "2026-12-10T16:51:39.524Z"}
ILERLEME {"sorgu": "A2_bolge", "yigin": 11, "satir": 29217, "girdi_hizi": 1778.1, "isleme_hizi": 1491.5, "yigin_ms": 19589, "watermark": "2026-12-10T16:51:50.812Z"}
ILERLEME {"sorgu": "A2_bolge", "yigin": 12, "satir": 19472, "girdi_hizi": 993.9, "isleme_hizi": 757.5, "yigin_ms": 25707, "watermark": "2026-12-10T16:52:07.347Z"}
ILERLEME {"sorgu": "A2_bolge", "yigin": 13, "satir": 35068, "girdi_hizi": 1363.7, "isleme_hizi": 494.0, "yigin_ms": 70984, "watermark": "2026-12-10T16:52:18.527Z"}
19:57:14 akış işi durduruldu (tepe)
── Tek bölümün kapasitesi (Kafka'nın kendi araçlarıyla; 143 B'lık kayıt = ölçülen olay boyutu) ──
Picked up JAVA_TOOL_OPTIONS: -XX:+IgnoreUnrecognizedVMOptions -XX:UseSVE=0
üretici (acks=all, 1 bölüm, 2.000.000 kayıt):
2000000 records sent, 111203.8 records/sec (15.17 MB/sec), 1711.34 ms avg latency, 4762.00 ms max latency, 1373 ms 50th, 4083 ms 95th, 4712 ms 99th, 4755 ms 99.9th.
tüketici (1 bölüm):
start.time, end.time, data.consumed.in.MB, MB.sec, data.consumed.in.nMsg, nMsg.sec, rebalance.time.ms, fetch.time.ms, fetch.MB.sec, fetch.nMsg.sec
2026-12-10 16:57:47:411, 2026-12-10 16:57:53:896, 272.7509, 42.0587, 2000000, 308404.0093, 4394, 2091, 130.4404, 956480.1530
```

# 12. Yapay zekâ kullanım beyanı (Z12)

| Araç | Hangi adımda | Ne kadar | Bizim yaptığımız |
|---|---|---|---|
| Claude (Anthropic) — Claude Code | Adım 6–14 betikleri (`is/`, `analiz/`, `deneyler/`, `calistir.sh`), README, bu raporun ilk taslağı | Kodun büyük kısmı ve rapor metninin ilk hâli | ‹Doldurun: hangi kararları kendiniz tartıştınız, hangi kodu okuyup değiştirdiniz, ölçümleri kimin bilgisayarında yeniden aldınız› |
| ‹başka araç› | | | |

Rapordaki bütün sayılar `kanit/olcumler.csv`'den otomatik dolduruldu (`analiz/rapor_uret.py`); hiçbir sayı elle yazılmadı. Ölçümleri grubun bilgisayarında `./calistir.sh hepsi` ile yeniden aldık ‹tarih, kimin bilgisayarı›.

# 13. Katkı beyanı

| Üye | Birincil sorumluluk | Yaptığı işler | Onay |
|---|---|---|---|
| ‹Ad Soyad› | Depolama ve toplu hat (Z2, Z4, Z5, Z7) | | ‹imza› |
| ‹Ad Soyad› | Akış hattı ve servis (Z3, Z6, Z8, Z9) | | ‹imza› |
| ‹Ad Soyad› | Veri kalitesi, bulgular ve rapor (Z1, Z10, Z11) | | ‹imza› |

Z0 ve Z11 birlikte yazıldı.

# Ekler

## Ek A · Ortam kanıtı

![Ek A · dogrula.sh --tam](../kanit/ortam.png)

## Ek B · Veri sözlüğü

| Alan | Tip | Anlamı | Örnek | Ölçülen aralık / not |
|---|---|---|---|---|
| olay_zamani | ISO-8601 metin (UTC) → timestamp | Ölçümün sensörde alındığı an (olay zamanı) | 2026-12-09T21:50:51.558Z | 2026-11-26 00:00:00.339000 → 2026-12-09 23:59:59.987000 |
| sensor_id | metin | Sensör kimliği (Kafka anahtarı) | sensor-133 | 200 farklı değer |
| bolge | metin | Sensörün coğrafi bölgesi | Marmara | 7 farklı değer |
| sicaklik | double, °C | Sıcaklık | 18.39 | yüzdelik 0/1/50/99/99,9/100: [4.19, 7.76, 21.69, 35.94, 56.68, 75.66] |
| nem | double, % | Bağıl nem | 49.6 | yüzdelik: [31.6, 39.9, 50.5, 67.5, 69.9, 74.9] |
| titresim | double, g | Titreşim | 0.24 | yüzdelik: [0.0, 0.084, 0.2, 0.326, 3.348, 3.999] |

Boyut tablosu `s3://ham/boyut/iot/sensorler.csv`: sensor_id, bolge, model, kurulum_yili (200 satır).

## Ek C · Bütün ölçümler

`kanit/olcumler.csv` (ölçüm adı, değer, birim, tekrar sayısı, açıklama).
