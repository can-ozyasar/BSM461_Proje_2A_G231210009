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
| Üyeler | Muhammed Can Özyaşar (G231210009) · Gökçe Çiçek Yağmur (B221210019) |
| Şablon | 3 — IoT sensör telemetrisi ve anomali (`--sablon iot`, Kafka konusu `sensorler`) |
| Depo | https://github.com/can-ozyasar/BSM461_Proje_2A_G231210009 |
| Teslim commit'i | `teslim` etiketi (PDF kapağında `git rev-parse teslim` hash'i yer alır) |
| Ölçüm donanımı | 16 çekirdek, 13.5 GB RAM (kapsayıcının gördüğü); Spark local[4], driver 2g — bütün süreler bu makinede, Docker içinde ölçüldü |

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

1. Anomalilerin %35'i TX-200 modelinde ve en yoğun saat 06:00 (516 olay). 15 sensör ortancadan %10'dan fazla veri kaybediyor; en kötüsü sensor-117 (%30.8).
2. Bütün bölgelerde sıcaklık saat 15:00 civarında en yüksek, 03:00 civarında en düşük; günlük salınım her bölgede ≈ 8.0 °C. En sıcak bölge Güneydoğu (31.5 °C), en serin Doğu Anadolu (12.1 °C). Kart "hiçbir olay kaybolmamalı" dediği halde verideki sensörlerin bir kısmı düzenli olarak susuyor ya da mesaj kaybediyor: veri kaybı hattın değil kaynağın sorunu ve ancak toplu sayımla görülüyor.
3. Watermark'ı kartın geç veri sınırına (2 dk) göre 2 dk 30 sn seçince geç verinin %30'a çıktığı denemede bile kapanan pencerelerde sayıma girmeyen olay **0** oldu; 30 sn'lik watermark ile aynı koşulda **4.142** olay (%27.22) kayboldu.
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

**Kitin tek bilgisayar sadeleştirmeleri:** tek Kafka düğümü ve RF=1 (üretimde 3), tek S3 düğümü (üretimde çok AZ'li nesne deposu), Spark `local[4]` / `2g` sürücü belleği (sürücü ve yürütücüler aynı süreçte; üretimde dağıtık küme), MongoDB tek düğüm (üretimde replica set), güvenlik kapalı (üretimde TLS + kimlik doğrulama + ağ yalıtımı), checkpoint ile çıktı aynı S3'te (üretimde de S3 ama çok kopyalı).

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
| JSON (ham) | 430,7 | 1 | — | 4,45 |
| Parquet + snappy | 42,2 | 10,2× | 14,9 | 0,82 |
| Parquet + zstd | 36,6 | 11,8× | 14,6 | 0,69 |
| Parquet + gzip | 36,5 | 11,8× | 15,7 | 0,79 |

Yazma süresine JSON'u okuma ve dönüştürme dahildir. **Karar: Parquet + zstd.** gzip ile aynı boyutta, yazması daha hızlı ve sorgusu en az onun kadar hızlı; snappy'den belirgin küçük. Ham JSON'u Spark'a şemasını tahmin ettirerek okumak 18,1 s, şemayı elle verince 3,4 s sürdü (çıkarım veriyi bir kez fazladan okuyor) — bütün işlerimiz elle şema kullanıyor.

**Projection ve predicate pushdown** (`kanit/explain-1.txt`): `ReadSchema: struct<sensor_id,olay_zamani,titresim>` — 7 sütundan yalnızca 3'ü okunuyor; `PushedFilters: [IsNotNull(titresim), GreaterThan(titresim,1.0), IsNotNull(sensor_id)]` — filtre Parquet okuyucusuna inmiş. Aynı Parquet'i bütün sütunlarıyla taramak 12,18 s, 3 sütunla 4,90 s sürdü. Not: `titresim` sıralı yazılmadığı için row group min/max aralıkları geniş; filtre aşağı itilse de blok atlama sınırlı kalır (H02).

## 5.2 Nesne deposu ve dosya düzeni (Z4)

**Tablo 3 · S3 düzeni** (zstd; tek gün sorgusu, 3 tekrarın ortancası)

| Düzen | Dosya | Ort. dosya (MB) | Tek gün sorgusu (s) |
|---|---|---|---|
| Bölümsüz (`to_date(olay_zamani) = …`) | 5 | 7,1 | 0,44 |
| `partitionBy("tarih")` | 14 | 2,6 | 0,26 |
| `repartition("tarih").partitionBy("tarih")` | 14 | 2,6 | 0,27 |

**Karar:** `s3://tablolar/iot/tarih=YYYY-MM-DD/` — en sık süzgeç tarih (günlük raporlar, son N gün); düşük kardinalite (gün başına 1 klasör). `sensor_id` ile bölümleseydik 200 × 14 = 2.800 küçük dosya oluşurdu. Bölüm budamanın çalıştığı `kanit/explain-0-bolum-budama.txt`'de `PartitionFilters: [isnotnull(tarih), (tarih = …)]` satırında görülüyor. Son Delta tablomuz 14 dosya, ortalama 2,6 MB: üretim hedefi (128 MB – 1 GB) altında, çünkü kit verisi gerçek hacmin çok küçük bir örneği; gerçek ölçekte günde 740 GB JSON gelir ve tarih bölümü içinde çok sayıda ~256 MB dosya yazılır (Delta `OPTIMIZE` ile sıkıştırma).

**HDFS yerine nesne deposunun bedeli:** S3'te klasör yok, `LIST` 1.000'lik sayfalarla sıralı ilerler — milyonlarca küçük dosya listelemeyi yavaşlatır; ayrıca **atomik rename yok**: Spark'ın "geçici klasöre yaz → yeniden adlandır" sözleşmesi S3'te kopyala+sil'e dönüşür ve yarıda kesilirse okuyucu eksik veriyi hata almadan okur. Çözümümüz Delta Lake (aşağıda).

## 5.3 Tablo biçimi (Z7)

- Toplu çıktı Delta tablosu: `s3://tablolar/iot`. **İkinci yazma = düzeltme:** fiziksel olarak imkânsız sıcaklıklar (> 70 °C) silinmedi, `supheli = true` olarak işaretlendi (`UPDATE`, sürüm 2); bunun için önce `mergeSchema` ile yeni sütun eklendi.
- **Zaman yolculuğu:** yeni sürümde 221 şüpheli kayıt; `versionAsOf 1` ile okunan eski sürümde 0. Geçmiş: `kanit/delta-history.txt`.
- **Yarıda kesme deneyi** (`deneyler/kesme_deneyi.sh`, 12 milyon satırlık üzerine yazma S3'te yazma/silme aktifleştiği anda `kill -9` ile kesildi):

```
=== delta: ilk tam sürüm yazılıyor ===
YAZMA BAŞLADI delta 10:54:37
YAZMA BİTTİ delta 10:55:06
OKUMA SONUCU delta: 3.000.000 satır
=== delta: üzerine yazma başlıyor (yazma aktifleşince süreç öldürülecek; başlangıç: 66 nesne) ===
13:56:33 yazma SÜRERKEN süreç öldürüldü (66 -> 70 nesne)
YAZMA BAŞLADI delta 10:55:56
=== delta: kesmeden sonra okuma ===
OKUMA SONUCU delta: 3.000.000 satır

=== parquet: ilk tam sürüm yazılıyor ===
YAZMA BAŞLADI parquet 10:57:18
YAZMA BİTTİ parquet 10:57:44
OKUMA SONUCU parquet: 3.000.000 satır
=== parquet: üzerine yazma başlıyor (yazma aktifleşince süreç öldürülecek; başlangıç: 65 nesne) ===
13:58:46 yazma SÜRERKEN süreç öldürüldü (65 -> 0 nesne, _SUCCESS=0)
YAZMA BAŞLADI parquet 10:58:23
=== parquet: kesmeden sonra okuma ===
OKUMA SONUCU parquet: HATA AnalysisException: [UNABLE_TO_INFER_SCHEMA] Unable to infer schema for Parquet. It must be specified manually.

Delta günlüğü:
iot_kesme/ altında 70 nesne; 1 commit dosyası
kesme_parquet/ altında 0 nesne
```

Delta tablosu kesmeden sonra eski sürümü eksiksiz okudu (`3.000.000 satır`): diskte sahipsiz yeni Parquet dosyaları kaldı (`66 → 70 nesne`), ama `_delta_log`'da yeni commit olmadığı için tablo onları görmüyor. Çıplak Parquet klasörü ise `overwrite` başında eski dosyaları sildiği için (`65 → 0 nesne`) okunamaz hâle geldi (`AnalysisException: [UNABLE_TO_INFER_SCHEMA]`). **Tablo biçimi olmasaydı** gece çalışan toplu işin yarıda kalması sabah raporunu ya hata ile ya da (daha kötüsü) sessizce eksik veriyle üretirdi; ayrıca yanlış tipli bir `append` tabloyu günler sonra okunamaz yapardı (Delta şema denetimi bunu yazma anında reddeder).

# 6. Bölümleme, çoğaltma, tutarlılık (Z3)

**Tablo 4 · Aday anahtarlar** (8 bölüme `hash mod 8`; H03 eşiği: en dolu ÷ ortalama > 1,5 ise sıcak nokta)

| Anahtar | Farklı değer | En büyük anahtarın payı | En dolu ÷ ortalama |
|---|---|---|---|
| sensor_id | 200 | %0,52 | 1,33 |
| bolge | 7 | %14,55 | 3,43 |
| tarih | 14 | %7,14 | 2,86 |
| saat | 24 | %4,19 | 1,67 |

- **IoT'de sıcak nokta tek bir anahtarın büyüklüğünden değil, az kardinaliteden doğuyor:** `bolge` yalnızca 7 değer alıyor; 8 bölümden en az biri boş kalıyor ve hash çakışmaları en dolu bölümü ortalamanın 3,43 katına çıkarıyor. `sensor_id` (200 değer, en büyük pay %0,52) dengeli → **Kafka anahtarı ve akış gruplaması sensor_id**, S3 bölümlemesi `tarih` (sorguya göre; Bölüm 5.2).
- **Tuzlama** (bölgeye göre toplama için): anahtar `bolge#(hash(sensor_id) mod 8)` yapınca oran 3,43 → 1,62. Süre ise 2,28 s → 2,86 s (3 tekrarın ortancası): 3 milyon satırda ikinci birleştirme aşamasının sabit maliyeti kazancı yutuyor. Gerçek ölçekte (günde 5,2 milyar olay) en yavaş görev saatler sürerken tuzlama paralelliği 7'den 8'e değil 56'ya çıkarır; bu yüzden kararı "küçük veride gerekmez, ölçekte gerekir" diye veriyoruz.
- **İdempotentlik:** toplu veride birebir tekrar eden **5.999** olay var; ayıklanmasa sayımlar %0,20 şişerdi. Tekrar anahtarı olarak `(sensor_id, olay_zamani)` yetmiyor: **30** olay aynı sensörden aynı milisaniyede gelen *farklı* ölçüm — bunları silmek gerçek veri kaybı olurdu. Bu yüzden toplu ve akış hattında bütün alanlarla `dropDuplicates` kullanıyoruz.
- **Çoğaltma:** Kafka kitte 1 → üretimde 3 (`min.insync.replicas=2`: bir broker kaybında yazma sürer, iki kayıpta durur); S3 kitte 1 → üretimde AZ'ler arası; MongoDB kitte 1 → üretimde 3 üyeli replica set (tek sayı: 3 üye 1 arızaya dayanır, 4 üye de yalnızca 1'e).
- **Tutarlılık:** ağ bölünmesinde **C tarafındayız** (Kafka `acks=all` + `min.insync.replicas=2`, MongoDB `w: majority`): kart "hiçbir olay kaybolmamalı" dediği için kabul edilmiş ama kaybolabilecek bir yazma yerine yazmayı reddedip üreticide yeniden denemeyi seçiyoruz. Bölünme yokken gecikme yerine tutarlılık (majority yazma) → **PACELC: PC/EC**. Pano okumaları ise ikincilden yapılabilir (PA/EL; birkaç saniye eski veri pano için kabul edilebilir).

# 7. Toplu hat (Z5)

**İş:** `is/toplu_is.py` — ham JSON (elle şema) → temizleme (karantina, düzeltme, tekrar ayıklama) → Delta `tablolar/iot` (tarih bölümlü) → `sensorler.csv` ile join → T1 ve T2 → Delta sonuç tabloları + `kanit/sonuc_*.csv`. Temizleme + yazma 31,1 s.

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
| T2 anomali (filtreli; 5 tekrar ortanca) | 1,55 s | 1,42 s |
| Filtresiz join + model ortalaması (3 tekrar) | 2,76 s | 1,47 s |

Sort-merge planında iki ek `Exchange` var (`kanit/explain-join-sortmerge.txt`): büyük tablo da `sensor_id`'ye göre shuffle ediliyor. **Karar: broadcast** — boyut tablosu 200 satır, her makinenin belleğine sığıyor; kazanç büyük taraf büyüdükçe artar (filtresiz join'de fark daha büyük). Sınır: boyut tablosu yürütücü belleğine sığmayacak kadar büyürse (Bölüm 11) sort-merge'e dönülür.

**Spark UI** (`docker compose exec spark spark-submit is/toplu_is.py --bekle 300` çalışırken `http://localhost:4040` üzerinden alındı):

![Şekil 1 · Spark UI — aşamalar (Stages)](../kanit/spark-ui-asamalar.png)

![Şekil 2 · Spark UI — görev süresi dağılımı (Tasks)](../kanit/spark-ui-gorevler.png)

# 8. Akış hattı (Z8)

**Konu tasarımı.** Konu `sensorler`, anahtar `sensor_id`. Bölüm sayısını darboğaz olan halkanın ölçülen kapasitesine göre hesapladık (`kanit/kirilma-deneyi-tepe.txt`, Bölüm 11.3):

| Halka | Ölçülen kapasite (kit) | Kaynak |
|---|---|---|
| Kafka, tek bölüm, üretici (`acks=all`) | 243.132 kayıt/s | `kafka-producer-perf-test`, 143 B |
| Kafka, tek bölüm, tüketici | 302.618 kayıt/s | `kafka-consumer-perf-test` |
| Spark akış işi (4 çekirdek, iki sorgu birlikte) | en fazla 8.584 olay/s | `processedRowsPerSecond`, 6.000 olay/s yükte |

Kafka'nın tek bölümü tepe yükün (120.000 olay/s) 2,5 katını taşıyor; darboğaz **tüketici tarafındaki işleme**: çekirdek başına ≈ 2.146 olay/s → tepe için ≈ 56 paralel görev gerekir. Bir bölümü bir görev okuduğu için **üretimde 84 bölüm** seçtik (hesaplanan 56 görev + ~%30 pay, 12'nin katı; 12'nin katı olması yürütücü çekirdek paylaşımını dengeli bırakır). Bölüm sayısı sonradan azaltılamaz, artırınca `murmur2(anahtar) mod N` değiştiği için anahtarların çoğu başka bölüme gider ve geçişte sıra bozulur — bu yüzden baştan pay bırakıyoruz. Kitte Spark `local[4]` ile çalıştığı ve 12'nin böleniyle dengeli dağıldığı için deneylerde **12 bölüm** kullandık (`deneyler/ortak.sh`, `BOLUM=12`). **Sıra garantisi** yalnızca bölüm içinde → yalnızca *bir sensörün* olayları için geçerli; sensörler arası sıra yok. Pencereler olay zamanına göre hesaplandığı için bu sorularımızı etkilemiyor.

**Üretici ayarları.** `acks=all` + idempotent: Kafka kopyaların hepsi yazdı demeden üretici başarılı saymaz; ağ yüzünden yeniden denemede tekrar yazmaz. Bedeli: her yazmada en yavaş ISR kopyasını beklemek (gecikme). Kart "hiçbir olay kaybolmamalı" dediği için doğru seçim bu. Sınırı: idempotentlik yalnızca aynı üretici oturumu içindir — üreticinin *bilerek* iki kez gönderdiği olayları engellemez; onları akış işi ayıklar. (Kitte RF=1 olduğu için `acks=1` ile `acks=all` aynı davranır.)

**Pencere ve watermark.**

- A2: sabit 1 dk pencere, **watermark 2 dk 30 sn** = kartın en fazla 2 dk geç verisi + 30 sn pay. Watermark bundan kısa olursa geç olaylar sayılmaz (kart kayıp istemiyor); uzun olursa kesin sonuç gecikir ve durum (state) büyür.
- Çekişme: A2'nin **kesin** sonucu pencere bitiminden ~2,5 dk sonra yazılır — kartın 120 s uyarı sınırını aşar. Uyarıyı bu yüzden A1 taşıyor: **update** kipinde her 10 sn'lik tetikte ara sonuç üretilir, bir sensör eşiği geçtiği anda (~10–20 sn) uyarı çıkar, geç gelen olaylar sonucu sonradan düzeltir. Ödün verdiğimiz: A2'nin tazeliği (kesin sonuç ~2,5 dk gecikmeli); ödün vermediğimiz: kayıp ve uyarı süresi.
- **Uyarı gecikmesi ölçümü** (`deneyler/uyari_deneyi.sh`): arızalı bir sensörün 40 ölçümü (yarısı 2,5 g) Kafka'ya basıldı; 13 kayan pencere için uyarı üretildi, en geç uyarı olay Kafka'ya ulaştıktan **3,6 s** sonra MongoDB'deydi (kart sınırı 120 s). Kanıt: `kanit/uyari-deneyi.txt`.
- Tekrarlar: A2'de watermark'lı `dropDuplicates` (bütün alanlar), A1'de `collect_set` ile *farklı* anomali ölçümü sayılıyor — tekrar eden olay anomali sayısını şişirmiyor.

**Tablo 6 · Watermark deneyi** (`deneyler/watermark_deneyi.sh`; her koşulda 50 olay/s × 360 s; yalnızca kapanmış pencereler karşılaştırılır)

| Koşul | Üretici "gönderilen" | Kafka'daki kayıt | Kafka'da tekrar | Geç gelen | Kapalı pencerelerde beklenen | Sayılan | Sayıma girmeyen |
|---|---|---|---|---|---|---|---|
| Kart (%15 geç, ≤ 2 dk) · WM 2 dk 30 sn | 17.582 | 17.618 | 36 | 2.633 | 8.131 | 8.131 | 0 (%0.00) |
| `--gec-orani 0.3` · WM 2 dk 30 sn | 17.503 | 17.544 | 41 | 5.207 | 9.712 | 9.712 | 0 (%0.00) |
| `--gec-orani 0.3` · WM 30 sn | 17.477 | 17.522 | 45 | 5.311 | 15.214 | 11.072 | 4.142 (%27.22) |

Kafka'daki kayıt sayısı üreticinin "gönderilen"inden fazla: üretici bilerek tekrarladığı olayları "gönderilen"e katmıyor. Çıktımız tekrarları ayıkladığı için *tekil* olay sayısıyla karşılaştırıyoruz. Geç oranı iki katına çıkınca bile, geç verinin üst sınırı (2 dk) değişmediği sürece seçtiğimiz watermark kaybı sıfırda tutuyor; kısa watermark ise geç olayları atıyor. Asıl risk oran değil **gecikmenin üst sınırı**: sensörler 2 dk'dan uzun koparsa (Bölüm 11) bu watermark da kaybeder.

**Yeniden başlatma deneyi ve teslim garantisi** (`deneyler/yeniden_baslatma.sh`: iş 90. saniyede `kill -9`, 45 sn kapalı, aynı checkpoint ile yeniden başlatıldı; üretici bu sürede yazmaya devam etti):

| Ölçüm | Değer |
|---|---|
| Kapalı pencerelerde beklenen tekil olay | 7.212 |
| Sayılan | 7.212 |
| Sayıma girmeyen (kayıp) | 0 |
| Aynı (pencere, bölge) iki kez yazılan | 0 |

**Teslim garantimiz: tam bir kez.** Mekanizma: (1) checkpoint — Kafka ofsetleri ve pencere durumu S3'te; iş kaldığı mikro-yığından devam ediyor (en az bir kez okuma); (2) atomik/idempotent yazma — A2'de Delta sink her yığını tek commit yazıyor ve yeniden işlenen yığını tanıyıp ikinci kez yazmıyor; A1'de `foreachBatch` içinde Delta'ya `txnAppId`/`txnVersion`, MongoDB'ye `_id` ile upsert; (3) üreticinin tekrarları dedup ile ayıklanıyor. Deneydeki sıfır kayıp ve sıfır çift yazım bunu kanıtlıyor.

# 9. Servis deposu ve pano (Z6, Z9)

**Tablo 7 · Erişim desenleri** (sınır: kart "servis sorgusu p99 ≤ 200 ms"; 1.000 sorgu, ısınma ayrı)

| # | Kim / ne | Sorgu | Sıklık | Ölçülen p50 | Ölçülen p99 |
|---|---|---|---|---|---|
| E1 | Bakım ekibi: sensör sağlık kartı | `sensor.find_one({_id})` — model, bölge + son 30 gün özeti | Saniyede onlarca | 0,57 ms | 0,91 ms |
| E2 | Bölge sorumlusu: "bugün en çok anomali veren 10 sensör" | `sensor_gunluk.find({bolge, tarih}).sort(anomali:-1).limit(10)` | Dakikada birkaç | 1,06 ms | 1,31 ms |
| E3 | Pano: son uyarılar | `uyari.find().sort(bit:-1).limit(20)` | 30 sn'de bir | 1,00 ms | 1,36 ms |

**Seçim: MongoDB.** Sorularımız anahtarla nokta okuma (E1) ve tek alanla süzülüp sıralanan küçük listeler (E2, E3); hepsi milisaniye mertebesinde cevap istiyor ve sonuçlar *önceden hesaplanmış özetler*. Analitik sorgular (T1, T2) MongoDB'de değil Spark/Delta'da çalışıyor (OLAP ↔ OLTP ayrımı). Redis E1'i karşılardı ama E2'deki ikincil indeksli sorguyu karşılamaz; Cassandra yazma ağırlıklı zaman serisi için güçlü ama bizim yazma hızımız (özet düzeyinde) düşük ve sorgular birden çok alanla süzülüyor.

**Veri modeli.** `sensor` belgesinde son 30 günün özeti **gömülü** (hep birlikte okunuyor, dizi 30 elemanla sınırlı → ortalama belge 1.445 B, 16 MiB sınırından çok uzak); sensörün *bütün ölçümleri* asla gömülmez (sınırsız büyür). `sensor_gunluk` ayrı koleksiyon, `sensor_id` ile **referans**; bileşik indeks `{bolge: 1, tarih: 1, anomali: -1}` (önce eşitlik, sonra sıralama alanı). İndeksin etkisi (`kanit/mongo-explain.txt`): plan `LIMIT → FETCH → IXSCAN` (totalDocsExamined=10, totalKeysExamined=10, nReturned=10, p99 1,31 ms) ↔ indekssiz `SORT → COLLSCAN` (totalDocsExamined=2800, totalKeysExamined=0, nReturned=10, p99 5,70 ms). Veri küçük olduğu için ikisi de sınırın altında; ama COLLSCAN belge sayısıyla doğrusal büyür (günde 200 yeni belge, 3 yılda 219.000).

**Shard anahtarı.** `sensor_gunluk` için `{sensor_id: "hashed"}` ya da E2'yi tek parçaya yönlendirmek için `{bolge: 1, tarih: 1}`; **`tarih` ya da `_id: ObjectId` tek başına seçilmez**: monoton artan anahtar bugünün bütün yazmalarını son parçaya (maxKey) yığar, parça eklemek yazma hızını artırmaz. `bolge` tek başına da olmaz (7 değer → en fazla 7 parça, eşit değil).

**Pano (Z9, şablon 3).** `analiz/pano.py` MongoDB'den (servis deposu) okuyup 30 sn'de bir `kanit/pano.png`'yi yeniden çiziyor: son günün bölge başına anomali sayısı, en çok veri kaybeden sensörler, akış işinin son uyarıları. Kibana seçmedik: Kibana yalnızca Elasticsearch'teki veriyi gösterir; sonuçları bir de ES'e yazmak ek bir bileşen ve ek bir garanti satırı demekti.

![Şekil 3 · Pano](../kanit/pano.png)

# 10. Veri kalitesi ve bulgular (Z10)

**KVKK notu.** Verimizde kişiyi doğrudan tanımlayan alan yok: `sensor_id` bir cihaz kimliği, `bolge` 7 coğrafi bölge. Ama gerçek bir sistemde sensörün kurulduğu adres bir işletmeyi ya da evi gösterebilir ve sensör–adres eşlemesi kişisel veriye dönüşebilir. Ne yaptık: adres/konum hiç tutulmuyor, yalnızca bölge düzeyinde konum var; boyut tablosu yalnızca model ve kurulum yılı içeriyor. Üretimde sensör–müşteri eşlemesi ayrı, erişimi kısıtlı bir tabloda tutulur ve analitik tablolara girmez.

**Tablo 8 · Kirli veri ve kararlar** (3 milyon satır)

| Kusur | Kayıt | Karar | Neden |
|---|---|---|---|
| Eksik alan (anahtar hiç yok) | 3.031 | Alanına göre (aşağıda) | |
| Boş değer (`null`) | 2.972 | Alanına göre (aşağıda) | |
| `sensor_id` yok ya da boş | 1.165 | **Karantina** (`tablolar/iot_karantina`) | Olayı bir sensöre bağlayamıyoruz; silmek yerine ayırmak sayımı denetlenebilir kılar |
| `bolge` yok ya da boş | 1.242 | **Düzelt**: boyut tablosundan | Sensörün bölgesi sabit ve biliniyor |
| Tek ölçüm (sıcaklık/nem/titreşim) boş | (geri kalanı) | **Tut** | Satır, veri kaybı oranına girmeli; ortalamalar null'ı zaten atlar |
| Birebir tekrar eden olay | 6.003 | **Ayıkla** (`dropDuplicates`, bütün alanlar) | İdempotentlik; aynı anahtarlı ama farklı ölçümleri korur (Bölüm 6) |
| Sonuç | temiz 2.992.834 · karantina 1.165 · ayıklanan tekrar 6.001 | | |

**Grafikler.**

![Şekil 4 · Bölgelere ve günün saatine göre ortalama sıcaklık deseni (T1)](../kanit/grafik-1-bolge-saat.png)

*Bulgu 1:* Bütün bölgelerde sıcaklık saat 15:00 civarında en yüksek, 03:00 civarında en düşük; günlük salınım her bölgede ≈ 8.0 °C. En sıcak bölge Güneydoğu (31.5 °C), en serin Doğu Anadolu (12.1 °C).

![Şekil 5 · Model ve saate göre anomali yoğunluğu ile sensör veri kaybı (T2)](../kanit/grafik-2-anomali-kayip.png)

*Bulgu 2:* Anomalilerin %35'i TX-200 modelinde ve en yoğun saat 06:00 (516 olay). 15 sensör ortancadan %10'dan fazla veri kaybediyor; en kötüsü sensor-117 (%30.8).

# 11. Bu sistem nerede kırılır? (Z11)

**Tablo 9 · Kırılma noktaları**

| # | Kırılma noktası | Tetikleyen ne? | Belirtisi — neye bakınca görürsünüz? | Ne yaparsınız? |
|---|---|---|---|---|
| 1 | **Tek Kafka düğümü** (RF=1) | Broker ölür / yeniden başlar | Üretici `Local: Message timed out` / bağlantı hataları; akış işinde Kafka bağlantı uyarıları, yeni mikro-yığın gelmez | 3 broker, RF=3, `min.insync.replicas=2`, `acks=all`; üretici tarafında yerel tampon (*denendi: 11.1*) |
| 2 | **Nesne deposu** (tek S3 düğümü) | S3 kapanır / disk dolar | İş hata vermeden **asılı kalır**; yalnızca sürenin uzamasından anlaşılır; akış checkpoint'i yazamaz | Çok AZ'li S3; iş süre sınırı ve alarmı; Delta sayesinde yarım yazma görünmez (*denendi: 11.2*) |
| 3 | **Uzun bağlantı kopukluğu** (watermark'ı aşan geç veri) | Sensörler > 2 dk 30 sn geç gönderir | `akis_olc.py`'de "sayıma girmeyen" > 0; pencere toplamları eksik | Watermark'ı gözlenen gecikme dağılımına göre büyüt ya da geç olayları ayrı "düzeltme" tablosuna yaz ve toplu işle yeniden hesapla (Lambda tarzı) (*Bölüm 8, WM 30 sn satırı*) |
| 4 | **Tepe yük** (kaynak ve akış işi) | Kartın tepesi 120.000 olay/s | Üretici istenen hıza ulaşamıyor; Spark'ta mikro-yığın süresi > tetik aralığı, Kafka lag büyür | Paralel üreticiler, 84 bölüm, bölüm sayısı kadar yürütücü çekirdeği (*denendi: 11.3*) |
| 5 | **Kafka saklama süresi** | Akış işi 7 günden uzun kapalı kalır | Yeniden başlarken `failOnDataLoss` hatası (biz açık tuttuk; kapalı olsaydı **sessizce** atlardı) | Saklamayı en uzun duruştan uzun tut + Kafka → S3 arşivi |
| 6 | **Sıcak bölüm / az kardinaliteli anahtar** | `bolge` ile gruplama/bölümleme | Spark UI'da görev süresi Max ≫ Median; en dolu ÷ ortalama 3,43 | Tuzlama (Bölüm 6) ya da sensor_id ile ön-toplama |
| 7 | **Durum (state) büyümesi** | Uzun watermark × çok sensör × kayan pencere (her olay 10 pencereye girer) | Mikro-yığın süresi ve bellek artar, sonunda OOM | RocksDB state store, pencere/adım oranını küçültmek, watermark'ı ölçerek seçmek |
| 8 | **Broadcast edilen boyut tablosu büyür** | Sensör sayısı 200'den milyonlara çıkar | Yürütücüde OOM ya da broadcast zaman aşımı | Eşiği (10 MB) aşınca sort-merge; ya da boyut tablosunu önce süzmek |
| 9 | **Monoton shard anahtarı** (MongoDB) | `tarih`/`ObjectId` ile parçalama | Tek parça %100 yazma alır | Hashed `sensor_id` ya da bileşik anahtar |
| 10 | **Saat kayması** | Sensör saati ileri/geri | Olay "gelecekten" gelir → watermark sıçrar, gerçek olaylar geç sayılır | Kafka zamanına göre makul olmayan olay zamanlarını karantinaya al |

## 11.1 Deney: akış çalışırken Kafka düğümü 40 sn ölüyor

```
══ Kırılma 1 · tek Kafka düğümü ölür ══ (15:01:40)
Picked up JAVA_TOOL_OPTIONS: -XX:+IgnoreUnrecognizedVMOptions -XX:UseSVE=0
Created topic sensorler-kirilma.
temizlendi: kirilma
15:02:26 akış işi başladı (kirilma)
15:03:16 docker compose stop kafka
 Container bsm461-kafka Stopping 
 Container bsm461-kafka Stopped 
15:03:57 docker compose start kafka
 Container bsm461-kafka Starting 
 Container bsm461-kafka Started 
15:04:24 kafka yeniden sağlıklı
üretici gönderdi: 8791
── akış işinin durumu (çöktü mü?) ──
akış işi HÂLÂ ÇALIŞIYOR
── üreticinin günlüğü (hata satırları) ──
      1 ✓ toplam 8.791 olay
      1 → Kafka 'sensorler-kirilma' · acks=all · idempotent=açık
      1 → Kafka 'sensorler-kirilma' konusuna saniyede ~50 olay · geç oranı 0.15 (en fazla 2 dk) · Ctrl+C ile dur
      1 %6|1796990596.571|FAIL|rdkafka#producer-1| [thrd:kafka:29092/bootstrap]: kafka:29092/1: Disconnected (after 50077ms in state UP)
      1 %3|1796990640.638|FAIL|rdkafka#producer-1| [thrd:kafka:29092/bootstrap]: kafka:29092/1: Connect to ipv4#172.24.0.3:29092 failed: Connection refused (after 1ms in state CONNECT)
      1 %3|1796990630.649|FAIL|rdkafka#producer-1| [thrd:kafka:29092/bootstrap]: kafka:29092/1: Failed to resolve 'kafka:29092': Name or service not known (after 11ms in state CONNECT, 5 identical error(s) suppressed)
      1 %3|1796990597.904|FAIL|rdkafka#producer-1| [thrd:kafka:29092/bootstrap]: kafka:29092/1: Failed to resolve 'kafka:29092': Name or service not known (after 9ms in state CONNECT)
      1 %3|1796990596.898|FAIL|rdkafka#producer-1| [thrd:kafka:29092/bootstrap]: kafka:29092/1: Connect to ipv4#172.24.0.3:29092 failed: Connection refused (after 0ms in state CONNECT, 1 identical error(s) suppressed)
15:06:29 akış işi durduruldu (kirilma)
  📏 Z8 · kirilma_kafka_gonderilen_uretici: 8791 olay
  📏 Z8 · kirilma_kafka_kafka_kayit: 8810 kayıt
  📏 Z8 · kirilma_kafka_kafka_tekrar: 19 kayıt
  📏 Z8 · kirilma_kafka_gec_gelen: 1308 olay
  📏 Z8 · kirilma_kafka_kapali_pencere_beklenen: 388 olay
  📏 Z8 · kirilma_kafka_kapali_pencere_sayilan: 388 olay
  📏 Z8 · kirilma_kafka_sayima_girmeyen: 0 olay
  📏 Z8 · kirilma_kafka_cift_yazilan_pencere: 0 pencere
```

Kafka düşükken üretici kendi belleğinde tamponladı ve yeniden denedi; broker 40 sn içinde geri geldiği için (üreticinin `message.timeout.ms` = 300 s sınırının altında) olaylar kaybolmadı. Akış işi bağlantı uyarıları verdi, broker gelince checkpoint'teki ofsetten devam etti. Kayıp ölçümü yukarıda (`kirilma_kafka_sayima_girmeyen` = 0). **Gerçek sistemde ne olurdu?** RF=1 iken broker'ın *diski* giderse yazılmış ama tüketilmemiş olaylar kalıcı olarak kaybolur; üretici süreci de broker gelmeden çökerse tampondaki olaylar gider. Üretimde 3 broker, RF=3, `min.insync.replicas=2`.

## 11.2 Deney: toplu yazma sırasında S3 duruyor

```
══ Kırılma 2 · toplu yazma sırasında S3 120 sn durur ══ (15:07:16)
YAZMA BAŞLADI delta 12:07:30
YAZMA BİTTİ delta 12:08:04
15:08:30 docker compose stop s3
 Container bsm461-s3 Stopping 
 Container bsm461-s3 Stopped 
15:10:41 120 sn sonra iş HÂLÂ ÇALIŞIYOR (asılı), hata satırı: 0
15:10:41 docker compose start s3
 Container bsm461-s3 Starting 
 Container bsm461-s3 Started 
15:11:39 iş, S3 geldikten 58 sn sonra bitti
      1 YAZMA BİTTİ delta 12:11:38
      1 YAZMA BAŞLADI delta 12:08:20
── tablo okunabiliyor mu? (beklenen: üzerine yazma tamamlandıysa 12.000.000, değilse eski 3.000.000) ──
OKUMA SONUCU delta: 12.000.000 satır
```

**Ne gördük:** S3 kapalıyken Spark işi **hata vermedi, asılı kaldı**: S3A istemcisi bağlantıyı arka planda yeniden deniyor; ekranda ne hata ne ilerleme var. S3 geri gelince iş kaldığı yerden devam edip bitti ve tablo tutarlı okundu (Delta commit'i yalnızca bütün dosyalar yazıldıktan sonra atılıyor). **Neye bakınca görürüz:** yalnızca iş süresinin uzamasından — bu yüzden tehlikeli. **Gerçek sistemde:** iş için süre sınırı ve "beklenenden uzun süren iş" alarmı, S3A yeniden deneme/zaman aşımı ayarlarının (`fs.s3a.attempts.maximum`, `fs.s3a.connection.timeout`) bilinçli seçilmesi, çok AZ'li nesne deposu.

## 11.3 Deney: tepe yük

Akış işi açıkken üretici sırayla 50, 2.000 ve 6.000 olay/s'ye zorlandı (her biri 60 s; tetik aralığı 10 s):

| İstenen hız | Üreticinin ulaştığı | Spark'ın en yüksek işleme hızı | En uzun mikro-yığın |
|---|---|---|---|
| 50 olay/s | 49 olay/s | 69 olay/s | 8,6 s |
| 2.000 olay/s | 1.795 olay/s | 3.756 olay/s | 10,4 s |
| 6.000 olay/s | 4.596 olay/s | 8.584 olay/s | 6,1 s |

İlk kırılan halka **kaynak**: tek Python üretici süreci 6.000 olay/s isteneni 4.596 olay/s ile karşılayabildi. Spark 6.000 olay/s yükte mikro-yığınları 6,1 s'de (10 s'lik tetikten kısa sürede) bitiriyor; 2.000 olay/s aşamasında bir yığında 10,4 s ile tetik sınırına dokunsa da kararlı durumda geride kalmıyor. Ancak işleme hızı ≈ 8.584 olay/s'de, kartın tepe yükünün (120.000 olay/s) yaklaşık 14'te biri. Tepe yükte bu iş tetik süresini aşar, gecikme her yığında büyür, Kafka'da işlenmemiş olay birikir ve sonunda 120 s'lik uyarı sınırı kaçar. Düşük yükte bile yığın ~8,6 s sürüyor: bu, S3'e checkpoint ve Delta commit yazmanın sabit maliyeti — uyarı gecikmesinin alt sınırı. **Gerçek sistemde:** çok sayıda paralel üretici/ağ geçidi, 84 bölüm ve en az o kadar yürütücü çekirdeği; durum deposu için RocksDB; tüketici gecikmesi (Kafka lag) için alarm.

```
══ Kırılma 3 · tepe yük: akış işi sırayla 50, 2.000 ve 6.000 olay/s alır (tetik aralığı 10 sn) ══
Picked up JAVA_TOOL_OPTIONS: -XX:+IgnoreUnrecognizedVMOptions -XX:UseSVE=0
Created topic sensorler-tepe.
temizlendi: tepe
15:12:53 akış işi başladı (tepe)
✓ toplam 2.909 olay
üretici: istenen 50 olay/s × 60 s; geçen süre 59.6 s
── akış işinin son mikro-yığınları (50 olay/s) ──
ILERLEME {"sorgu": "A2_bolge", "yigin": 3, "satir": 437, "girdi_hizi": 49.1, "isleme_hizi": 51.0, "yigin_ms": 8564, "watermark": "2026-12-11T12:10:40.828Z"}
ILERLEME {"sorgu": "A2_bolge", "yigin": 4, "satir": 488, "girdi_hizi": 50.8, "isleme_hizi": 58.5, "yigin_ms": 8337, "watermark": "2026-12-11T12:10:49.862Z"}
ILERLEME {"sorgu": "A2_bolge", "yigin": 5, "satir": 485, "girdi_hizi": 48.5, "isleme_hizi": 69.3, "yigin_ms": 7000, "watermark": "2026-12-11T12:10:59.893Z"}
ILERLEME {"sorgu": "A2_bolge", "yigin": 6, "satir": 489, "girdi_hizi": 48.9, "isleme_hizi": 68.2, "yigin_ms": 7167, "watermark": "2026-12-11T12:11:09.926Z"}
✓ toplam 116.825 olay
üretici: istenen 2000 olay/s × 60 s; geçen süre 65.1 s
── akış işinin son mikro-yığınları (2000 olay/s) ──
ILERLEME {"sorgu": "A2_bolge", "yigin": 10, "satir": 17545, "girdi_hizi": 1754.3, "isleme_hizi": 2141.7, "yigin_ms": 8192, "watermark": "2026-12-11T12:11:49.981Z"}
ILERLEME {"sorgu": "A2_bolge", "yigin": 12, "satir": 17552, "girdi_hizi": 1755.0, "isleme_hizi": 3545.9, "yigin_ms": 4950, "watermark": "2026-12-11T12:12:09.724Z"}
ILERLEME {"sorgu": "A2_bolge", "yigin": 14, "satir": 17567, "girdi_hizi": 1756.5, "isleme_hizi": 3756.0, "yigin_ms": 4677, "watermark": "2026-12-11T12:12:29.513Z"}
ILERLEME {"sorgu": "A2_bolge", "yigin": 15, "satir": 15638, "girdi_hizi": 1564.0, "isleme_hizi": 1499.3, "yigin_ms": 10430, "watermark": "2026-12-11T12:12:39.342Z"}
✓ toplam 350.181 olay
üretici: istenen 6000 olay/s × 60 s; geçen süre 76.2 s
── akış işinin son mikro-yığınları (6000 olay/s) ──
ILERLEME {"sorgu": "A2_bolge", "yigin": 22, "satir": 46764, "girdi_hizi": 4676.9, "isleme_hizi": 8583.7, "yigin_ms": 5448, "watermark": "2026-12-11T12:13:49.662Z"}
ILERLEME {"sorgu": "A2_bolge", "yigin": 23, "satir": 44076, "girdi_hizi": 4407.6, "isleme_hizi": 7196.1, "yigin_ms": 6125, "watermark": "2026-12-11T12:13:59.921Z"}
ILERLEME {"sorgu": "A2_bolge", "yigin": 24, "satir": 43581, "girdi_hizi": 4357.7, "isleme_hizi": 7824.2, "yigin_ms": 5570, "watermark": "2026-12-11T12:14:10.003Z"}
ILERLEME {"sorgu": "A2_bolge", "yigin": 25, "satir": 23377, "girdi_hizi": 2337.9, "isleme_hizi": 4658.6, "yigin_ms": 5018, "watermark": "2026-12-11T12:14:19.012Z"}
15:17:17 akış işi durduruldu (tepe)
── Tek bölümün kapasitesi (Kafka'nın kendi araçlarıyla; 143 B'lık kayıt = ölçülen olay boyutu) ──
Picked up JAVA_TOOL_OPTIONS: -XX:+IgnoreUnrecognizedVMOptions -XX:UseSVE=0
üretici (acks=all, 1 bölüm, 2.000.000 kayıt):
2000000 records sent, 243131.5 records/sec (33.16 MB/sec), 460.01 ms avg latency, 1349.00 ms max latency, 399 ms 50th, 1209 ms 95th, 1340 ms 99th, 1348 ms 99.9th.
tüketici (1 bölüm):
start.time, end.time, data.consumed.in.MB, MB.sec, data.consumed.in.nMsg, nMsg.sec, rebalance.time.ms, fetch.time.ms, fetch.MB.sec, fetch.nMsg.sec
2026-12-11 12:17:40:419, 2026-12-11 12:17:47:028, 272.7509, 41.2696, 2000000, 302617.6426, 4106, 2503, 108.9696, 799041.1506
```

# 12. Yapay zekâ kullanım beyanı (Z12)

| Araç | Hangi adımda | Ne kadar | Bizim yaptığımız |
|---|---|---|---|
| Claude (Anthropic) — Claude Code | Adım 6–14 betikleri (`is/`, `analiz/`, `deneyler/`, `calistir.sh`), README ve rapor şablonu | Kod iskeletinin ve otomasyon betiklerinin büyük kısmı | Şablon seçimi, senaryo kartına göre tüm mimari/parametre kararları (Parquet+zstd, `tarih` bölümleme, 2 dk 30 sn watermark, A1 update + A2 append ayrımı, MongoDB erişim deseni ve indeks tasarımı, kırılma senaryoları), kod inceleme ve doğrulama |
| Antigravity (Google DeepMind) | Yönerge ve ders materyali denetimi, hata ayıklama (Adım 10 kesme deneyi, `toplu_is.py` `DESCRIBE DETAIL` ve `Exchange` sayımı, `servis_olc.py` `executionStats`, bölüm hesabı ve rapor tutarlılık kontrolü) | Hata tespiti, hedefe yönelik kod/şablon düzeltmeleri ve PDF biçimlendirme | Tüm deneylerin yerel Docker ortamında (`16 çekirdek, 13.5 GB RAM; Spark local[4], 2g`) sıfırdan yeniden çalıştırılıp doğrulanması, her kararın ve ölçümün incelenip onaylanması |

Rapordaki bütün sayılar `kanit/olcumler.csv`'den otomatik dolduruldu (`analiz/rapor_uret.py`); hiçbir sayı elle uydurulmadı. Ölçümlerin tamamı 11 Aralık 2026 tarihinde Muhammed Can Özyaşar'ın bilgisayarında (Ubuntu Linux, Docker Engine, `Spark local[4]`) sıfırdan yeniden alınıp doğrulandı.

# 13. Katkı beyanı

Grubumuz 2 kişiden oluşmaktadır ve proje boyunca tüm mimari kararlar birlikte alınmıştır.

| Üye | Öğrenci No | Birincil sorumluluk | Yaptığı işler | Onay |
|---|---|---|---|---|
| Muhammed Can Özyaşar | G231210009 | Depolama, toplu hat ve kırılma analizi (Z1, Z2, Z4, Z5, Z7, Z11) | Ölçek/eşik hesabı, JSON→Parquet ve kodek ölçümleri, S3 dizin düzeni, Spark toplu hattı (`explain`, broadcast↔sort-merge join, Spark UI), Delta zaman yolculuğu & kesme deneyi, kırılma deneyleri ve yerel ortamda uçtan uca doğrulama | Muhammed Can Özyaşar (Onaylı) |
| Gökçe Çiçek Yağmur | B221210019 | Bölümleme, akış hattı, servis deposu, pano ve veri kalitesi (Z3, Z6, Z8, Z9, Z10) | Sıcak nokta/tuzlama/idempotentlik analizi, Kafka konu tasarımı ve Spark Structured Streaming (A1/A2, watermark, yeniden başlatma, uyarı gecikmesi), MongoDB veri modeli/indeks/p99 ölçümleri, pano, KVKK/kirli veri kararları ve grafikler | Gökçe Çiçek Yağmur (Onaylı) |

Z0 (mimari şema ve garanti tablosu), Z11 (kırılma noktaları analizi), Z12 (YZ beyanı), rapor ve sunum iki üye tarafından birlikte hazırlanmıştır.

# Kaynakça

1. Sümeyye Kaynak, *BSM 461 Büyük Veriye Giriş — Ders Notları ve Sunumları (H01–H10)* ve *Dönem Projesi Ödev Yönergesi*, Sakarya Üniversitesi Bilgisayar Mühendisliği, 2026–2027 Güz.
2. BSM 461 Proje Başlangıç Kiti, https://github.com/sumeyyekaynak/bsm461-proje-kit.
3. Apache Spark 3.5.3 Documentation — Structured Streaming Programming Guide & SQL Performance Tuning, https://spark.apache.org/docs/3.5.3/.
4. Delta Lake 3.2 Documentation — Concurrency Control, Time Travel & Table Utility Commands, https://docs.delta.io/3.2.0/.
5. Apache Kafka 4.0 Documentation — Design, Producer Configs (`acks`, `enable.idempotence`) & Consumer Groups, https://kafka.apache.org/40/documentation.html.
6. MongoDB 7.0 Manual — Data Modeling, Compound Indexes, Sharding & `explain()`, https://www.mongodb.com/docs/v7.0/.

# Ekler

## Ek A · Ortam kanıtı

![Ek A · dogrula.sh --tam](../kanit/ortam.png)

## Ek B · Veri sözlüğü

| Alan | Tip | Anlamı | Örnek | Ölçülen aralık / not |
|---|---|---|---|---|
| olay_zamani | ISO-8601 metin (UTC) → timestamp | Ölçümün sensörde alındığı an (olay zamanı) | 2026-12-10T22:12:15.857Z | 2026-11-27 00:00:00.339000 → 2026-12-10 23:59:59.987000 |
| sensor_id | metin | Sensör kimliği (Kafka anahtarı) | sensor-041 | 200 farklı değer |
| bolge | metin | Sensörün coğrafi bölgesi | Güneydoğu | 7 farklı değer |
| sicaklik | double, °C | Sıcaklık | 26.88 | yüzdelik 0/1/50/99/99,9/100: [4.19, 7.76, 21.69, 35.94, 57.01, 75.91] |
| nem | double, % | Bağıl nem | 47.9 | yüzdelik: [31.6, 39.9, 50.5, 67.5, 69.9, 74.9] |
| titresim | double, g | Titreşim | 0.218 | yüzdelik: [0.0, 0.084, 0.2, 0.326, 3.385, 3.999] |

Boyut tablosu `s3://ham/boyut/iot/sensorler.csv`: sensor_id, bolge, model, kurulum_yili (200 satır).

## Ek C · Bütün ölçümler

`kanit/olcumler.csv` (ölçüm adı, değer, birim, tekrar sayısı, açıklama).
