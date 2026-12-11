# BSM461_Proje_2A_G231210009 — IoT sensör telemetrisi ve anomali (Şablon 3)

BSM 461 Büyük Veriye Giriş · 2026-2027 Güz · Grup kodu **G231210009** · Şube **2A**

Uçtan uca büyük veri hattı: 200 sensörün sıcaklık/nem/titreşim ölçümleri Kafka'ya akar, Spark Structured Streaming
anomali uyarısı ve bölge eğilimi üretir; geçmiş veri S3'te JSON → Delta Lake toplu hattından geçer; sonuçlar MongoDB
servis deposundan pano ile sunulur. Ayrıntılar ve gerekçeler: `rapor/rapor.md`.

```
 Sensör ─▶ uretici.py ─▶ Kafka 4.0 (sensorler, 12 bölüm) ─▶ Spark akış (is/akis_is.py) ─▶ Delta (S3) + MongoDB ─▶ pano
    └──────▶ S3 ham/iot (JSON) ─────────────────────────▶ Spark toplu (is/toplu_is.py) ─▶ Delta + MongoDB ───┘
```

---

## 1. Gereksinimler

- Docker Desktop (Windows/macOS) ya da Docker Engine + Compose (Linux); Docker'a **en az 5 GB** bellek, 20 GB boş disk
- İlk kurulumda internet (imajlar ~3 GB, Spark kütüphaneleri ~300 MB)
- **Windows:** komutları **Git Bash** ya da **WSL** içinde çalıştırın (`.sh` betikleri PowerShell'de çalışmaz).
  `.sh` dosyaları `bash\r: bad interpreter` hatası verirse: `git config core.autocrlf false` ile yeniden klonlayın ya da
  dosyaları LF satır sonuyla kaydedin. PowerShell kullanacaksanız 4. bölümdeki tek tek komutlar aynen çalışır.

Başlangıç kitine göre değişiklikler:
- `araclar/Dockerfile`'a pano/grafikler için `matplotlib` eklendi; bu yüzden `docker-compose.yml`'de araç imajının etiketi `bsm461-araclar:2` → `:3` yapıldı (`pull_policy: build` ile yerelde kurulur; `calistir.sh hazirlik` önce `docker compose build araclar` çalıştırır).
- `spark-defaults.conf`'ta yerel çalışmada tutarlı paralellik ve kararlı bellek için `spark.master local[4]`, `spark.driver.memory 2g` ve `spark.sql.shuffle.partitions 8` ayarlandı.
- Spark kapsayıcısına `pymongo` çalışma anında `calistir.sh hazirlik` ile kurulur.
- Kitin `is/toplu_is.py` dosyası projenin toplu işiyle değiştirildi.

## 2. Sıfırdan çalıştırma — tek komut

```bash
git clone https://github.com/can-ozyasar/BSM461_Proje_2A_G231210009.git
cd BSM461_Proje_2A_G231210009
./calistir.sh hepsi                   # ≈ 1 saat 10 dk; kanit/ ve rapor/ klasörlerini doldurur
```

Ya da parça parça:

| Komut | Ne yapar | Süre* |
|---|---|---|
| `./calistir.sh hazirlik` | Kapsayıcılar + MongoDB, `kanit/senaryo.txt`, `dogrula.sh --tam` → `kanit/ortam.txt` | 5–15 dk (ilk sefer) |
| `./calistir.sh toplu` | 3 milyon olay üretir; Adım 3–10 ve 12: ölçek, biçim, sıcak nokta, toplu iş, Delta, kesme deneyi, MongoDB, grafikler, pano | ≈ 12 dk |
| `./calistir.sh akis` | Adım 11: watermark deneyi (3 koşul), yeniden başlatma deneyi, A1 uyarı gecikmesi | ≈ 45 dk |
| `./calistir.sh kirilma` | Adım 14: Kafka düşer, S3 düşer, tepe yük + Kafka bölüm kapasitesi | ≈ 10 dk |
| `./calistir.sh rapor` | `kanit/olcumler.csv` → `rapor/rapor.md`, `rapor/sunum.md` (+ pandoc varsa `.docx` / `.pptx`) | saniyeler |

\* 4 çekirdek / 16 GB RAM'li bir makinede ölçülen süreler.

Başka bir grup kodu için: `GRUP=<kod> ./calistir.sh hepsi`. Aynı kod her seferinde **aynı veriyi** üretir;
sayımlar (satır, kusur, anomali) değişmez, süreler makineye göre değişir.

**Elle alınacak üç ekran görüntüsü** (`kanit/` altına):

1. `ortam.png` — `./dogrula.sh --tam` çıktısı
2. `spark-ui-asamalar.png`, `spark-ui-gorevler.png` — şu komut çalışırken http://localhost:4040 → *Stages* ve bir aşamanın *Task* süre dağılımı:
   `docker compose exec spark spark-submit is/toplu_is.py --bekle 300`
3. (İsteğe bağlı) pano: `docker compose exec araclar python analiz/pano.py` çalışırken `kanit/pano.png`

## 3. Beklenen çıktı

`./calistir.sh toplu` sonunda ekranda `📏` ile başlayan ölçüm satırları ve şuna benzer bulgular görünür:

```
📏 Z1 · olay_basi_json: 142.84 bayt/olay
📏 Z2 · json_parquet_oran_zstd: 11.76 kat
📏 Z3 · bolge_en_dolu_bolum_ort_orani: 3.43 kat
📏 Z10 · karantina_kayit: 1165 kayıt
Bulgu: bütün bölgelerde sıcaklık saat 15:00 civarında en yüksek, 03:00 civarında en düşük; ...
Bulgu: anomalilerin %35'i TX-200 modelinde ve en yoğun saat 06:00 (516 olay). ...
```

Kesme deneyinin beklenen sonucu (`kanit/kesme-deneyi.txt`): Delta kesmeden sonra `3.000.000 satır` okunur,
çıplak Parquet `UNABLE_TO_INFER_SCHEMA` hatası verir. Akış deneylerinde (`kanit/watermark-deneyi.txt`,
`kanit/yeniden-baslatma-deneyi.txt`) seçilen watermark ile *sayıma girmeyen* ve *çift yazılan pencere* 0'dır.

## 4. Tek tek komutlar (PowerShell dahil her yerde)

```bash
docker compose build araclar
docker compose up -d
docker compose --profile servis up -d
docker compose exec spark pip install pymongo==4.10.1
docker compose exec araclar python araclar/senaryo.py --grup G231210009 --sablon iot > kanit/senaryo.txt
docker compose exec araclar python araclar/uretici.py --grup G231210009 --sablon iot --toplu 3000000 --gun 14

docker compose exec spark spark-submit is/a1_tani.py        # Adım 3–4  · veri sözlüğü, kusurlar, ölçek (Z1, Z10)
docker compose exec spark spark-submit is/a2_bicim.py       # Adım 6    · JSON↔Parquet, kodekler, S3 düzeni (Z2, Z4)
docker compose exec spark spark-submit is/a3_sicak.py       # Adım 7    · sıcak nokta, tuzlama, tekrarlar (Z3)
docker compose exec spark spark-submit is/toplu_is.py --olcum   # Adım 8 · toplu iş, explain, join kararı (Z5, Z10)
docker compose exec spark spark-submit is/a4_delta.py       # Adım 10   · ikinci yazma, geçmiş, versionAsOf (Z7)
docker compose exec spark spark-submit is/a5_servis.py      # Adım 9    · MongoDB'ye yükleme (Z6)
docker compose exec araclar python analiz/servis_olc.py     # Adım 9    · p50/p99, explain (Z6)
docker compose exec araclar python analiz/grafikler.py      # Adım 8.6  · iki grafik (Z10)
docker compose exec araclar python analiz/pano.py           # Adım 12   · pano, 30 sn'de bir (Z9)

# Akış hattı (iki terminal)
docker compose exec araclar python araclar/uretici.py --grup G231210009 --sablon iot --hiz 50
docker compose exec spark spark-submit is/akis_is.py                          # konsola
docker compose exec spark spark-submit is/akis_is.py --cikti delta --mongo    # Delta + MongoDB
```

Konu tasarımı (12 bölüm) elle: 
`docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic sensorler --partitions 12`

## 5. Depo düzeni

```
README.md                 bu dosya
calistir.sh               her şeyi sırayla çalıştırır
docker-compose.yml        kitle aynı (yalnızca araç imajı etiketi :3)
araclar/                  kitin araçları (Dockerfile'a matplotlib eklendi)
is/
  ortak_proje.py          ortak yollar, şema, ölçüm yazıcı (kanit/olcumler.csv)
  a1_tani.py              Adım 3–4  · Z1, Z10
  a2_bicim.py             Adım 6    · Z2, Z4
  a3_sicak.py             Adım 7    · Z3
  toplu_is.py             Adım 8    · Z5, Z10 (toplu hat)
  a4_delta.py             Adım 10   · Z7
  a4_kesme_yaz.py         Adım 10.4 · kesme deneyinin yazan tarafı
  a5_servis.py            Adım 9    · Z6 (MongoDB yükleme)
  akis_is.py              Adım 11   · Z8 (akış hattı: A1 uyarı, A2 bölge eğilimi)
  akis_olc.py             Adım 11   · Kafka ↔ çıktı karşılaştırması
  delta_gecmis.py         yardımcı: Delta geçmişini yazdırır
analiz/
  servis_olc.py Z6 · uyari_olc.py Z8 · grafikler.py Z10 · pano.py Z9 · rapor_uret.py rapor/sunum · olcum.py
deneyler/
  kesme_deneyi.sh Z7 · watermark_deneyi.sh, yeniden_baslatma.sh, uyari_deneyi.sh Z8 · kirilma_deneyi.sh Z11
kanit/                    ölçümler (olcumler.csv), explain-*.txt, grafikler, deney günlükleri, senaryo kartı
rapor/                    sablon.md (yer tutuculu) → rapor.md / rapor.docx
```

Ham veri depoya konmaz: `--grup G231210009` ile aynı veri yeniden üretilir.

## 6. Sorun giderme

| Belirti | Çözüm |
|---|---|
| `ModuleNotFoundError: pymongo` (Spark) | `docker compose exec spark pip install pymongo==4.10.1` (kapsayıcı yeniden oluşturulunca tekrar) |
| `pull access denied for bsm461-araclar` | Araç imajı Docker Hub’da yoktur, yerelde kurulur: `docker compose build araclar`, sonra komutu tekrarlayın |
| `ModuleNotFoundError: matplotlib` (araclar) | `docker compose build araclar && docker compose up -d araclar` (eski `:2` imajı kullanılıyor) |
| Akış deneyinde "kapalı pencere yok" | Üretim süresi watermark'tan kısa kalmış; `./deneyler/watermark_deneyi.sh 360` |
| Spark `OutOfMemory` / kapsayıcı 137 ile düşüyor | Docker belleğini artırın; aynı anda tek Spark işi çalıştırın; Kibana/ES kapalı kalsın |
| Kitin diğer sorunları | `KIT-README.md` → "Sık karşılaşılan sorunlar" |

Durdurma: `docker compose --profile servis stop` · Her şeyi silme: `docker compose --profile servis down -v`

## 7. Teslim

```bash
git tag teslim && git push origin teslim
git rev-parse teslim          # rapor kapağına
```
