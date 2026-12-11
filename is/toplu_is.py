# -*- coding: utf-8 -*-
"""TOPLU HAT (Z5 + Z7 + Z10) — Şablon 3 · IoT sensör telemetrisi.

  docker compose exec spark spark-submit is/toplu_is.py                # tam çalıştırma
  docker compose exec spark spark-submit is/toplu_is.py --bekle 300    # sonda 300 s bekle → Spark UI ekran görüntüsü
  docker compose exec spark spark-submit is/toplu_is.py --olcum        # + broadcast ↔ sort-merge performans ölçümü

Hat:  s3://ham/iot (JSON)  →  temizleme (karantina + düzeltme + tekrar ayıklama)
      →  Delta: s3://tablolar/iot (tarih'e göre bölümlü, gün başına 1 dosya) + s3://tablolar/iot_karantina
      →  boyut tablosuyla join (sensorler.csv)  →  iki toplu soru  →  Delta sonuç tabloları + kanit/*.csv

Toplu sorular:
  T1 (eğilim)  Bölgelerin günün saatine göre sıcaklık deseni nasıl? (bölge × Türkiye saati ortalaması)
  T2 (sıralama) Hangi sensörler en çok veri kaybediyor ve anomaliler hangi model ve saatte yoğunlaşıyor?
"""
import argparse, csv, time
from pyspark.sql import functions as F, Window
from ortak_proje import (BOYUT, HAM, KANIT, KARANTINA, SEMA, TABLO, TITRESIM_ESIK,
                         olc, olcum_yaz, s3_boyut, spark_ac)

ap = argparse.ArgumentParser()
ap.add_argument("--bekle", type=int, default=0, help="sonda kaç saniye beklensin (Spark UI için)")
ap.add_argument("--olcum", action="store_true", help="join stratejisi performans ölçümünü de yap")
a = ap.parse_args()

spark = spark_ac("toplu-iot")
SONUC = TABLO + "_sonuc"

# ── 1. Oku (elle şema) ─────────────────────────────────────────────────────
t0 = time.perf_counter()
ham = (spark.read.schema(SEMA).json(HAM)
       .withColumn("olay_zamani", F.to_timestamp("olay_zamani")))
ham_sayi = ham.count()
print(f"ham satır: {ham_sayi:,}  ({time.perf_counter()-t0:.1f} s)")
sensorler = spark.read.option("header", True).option("inferSchema", True).csv(BOYUT)

# ── 2. Temizleme kararı (Z10) ──────────────────────────────────────────────
#   • sensor_id ya da olay_zamani yok        → KARANTİNA (olayı bir sensöre/zamana bağlayamayız)
#   • üç ölçümün hepsi boş                    → KARANTİNA (taşıdığı bilgi yok)
#   • bolge boş                               → DÜZELT: boyut tablosundan (sensor_id → bolge) doldur
#   • tek bir ölçüm boş (sicaklik/nem/titresim)→ TUT: satır, kayıp oranı sayımına girer; ortalamalar null'ı atlar
#   • birebir aynı olay iki kez               → AYIKLA: dropDuplicates(bütün alanlar) (idempotentlik, H3)
#     (yalnızca (sensor_id, olay_zamani) yetmez: aynı milisaniyede aynı sensörden iki FARKLI ölçüm olabiliyor)
kusurlu = (F.col("sensor_id").isNull() | F.col("olay_zamani").isNull()
           | (F.col("sicaklik").isNull() & F.col("nem").isNull() & F.col("titresim").isNull()))
karantina = ham.filter(kusurlu).withColumn("neden", F.when(F.col("sensor_id").isNull(), "sensor_id yok")
                                                     .when(F.col("olay_zamani").isNull(), "olay_zamani yok")
                                                     .otherwise("ölçüm yok"))
bolge_duzelt = sensorler.select("sensor_id", F.col("bolge").alias("bolge_boyut"))
iyi = ham.filter(~kusurlu)
bolgesiz = iyi.filter(F.col("bolge").isNull()).count()
temiz = (iyi.join(F.broadcast(bolge_duzelt), "sensor_id", "left")
            .withColumn("bolge", F.coalesce("bolge", "bolge_boyut")).drop("bolge_boyut")
            .dropDuplicates(["sensor_id", "olay_zamani", "bolge", "sicaklik", "nem", "titresim"]))

# ── 3. Delta'ya yaz: gün başına 1 dosya (küçük dosya problemi, Z4) ──────────
t0 = time.perf_counter()
(temiz.repartition("tarih").write.format("delta").mode("overwrite")
      .option("compression", "zstd").partitionBy("tarih").save(TABLO))
yazma = time.perf_counter() - t0
karantina.write.format("delta").mode("overwrite").save(KARANTINA)

tablo = spark.read.format("delta").load(TABLO)
temiz_sayi = tablo.count()
k_sayi = spark.read.format("delta").load(KARANTINA).count()
olcum_yaz("8", "Z10", "karantina_kayit", k_sayi, "kayıt", aciklama=f"%{100*k_sayi/ham_sayi:.3f} · s3://tablolar/iot_karantina")
olcum_yaz("8", "Z10", "bolge_duzeltilen", bolgesiz, "kayıt", aciklama="bolge boyut tablosundan dolduruldu")
olcum_yaz("8", "Z10", "tekrar_ayiklanan", ham_sayi - k_sayi - temiz_sayi, "kayıt", aciklama="dropDuplicates(bütün alanlar)")
olcum_yaz("8", "Z10", "temiz_kayit", temiz_sayi, "kayıt")
detay = spark.sql(f"DESCRIBE DETAIL delta.`{TABLO}`").first()
dosya = int(detay["numFiles"])
bayt = int(detay["sizeInBytes"])
olcum_yaz("8", "Z4", "delta_dosya_sayisi", dosya, "dosya", aciklama="s3://tablolar/iot aktif dosyalar (DESCRIBE DETAIL; gün başına 1 dosya)")
olcum_yaz("8", "Z4", "delta_ort_dosya", bayt / max(dosya, 1) / 1e6, "MB")
olcum_yaz("8", "Z5", "temizle_yaz_sure", yazma, "s", aciklama="JSON oku + temizle + Delta yaz (tek tur)")
for r in spark.read.format("delta").load(KARANTINA).groupBy("neden").count().collect():
    olcum_yaz("8", "Z10", f"karantina_{r['neden'].replace(' ', '_')}", r["count"], "kayıt")


# ── 4. Toplu sorular — her çağrıda sıfırdan kurulur (ölçüm tuzağı: shuffle yeniden kullanımı) ──
def t1():
    """Bölge × Türkiye saati: ortalama sıcaklık."""
    t = spark.read.format("delta").load(TABLO)
    return (t.filter(F.col("sicaklik").isNotNull())
             .withColumn("tr_saat", F.hour(F.from_utc_timestamp("olay_zamani", "Europe/Istanbul")))
             .groupBy("bolge", "tr_saat")
             .agg(F.round(F.avg("sicaklik"), 2).alias("ort_sicaklik"), F.count("*").alias("olay"))
             .orderBy("bolge", "tr_saat"))


def t2_anomali():
    """Anomali (titreşim > eşik) · boyut tablosuyla join · model × Türkiye saati."""
    t = spark.read.format("delta").load(TABLO)
    s = spark.read.option("header", True).option("inferSchema", True).csv(BOYUT).select("sensor_id", "model")
    return (t.filter(F.col("titresim") > TITRESIM_ESIK).select("sensor_id", "olay_zamani")
             .join(s, "sensor_id")
             .withColumn("tr_saat", F.hour(F.from_utc_timestamp("olay_zamani", "Europe/Istanbul")))
             .groupBy("model", "tr_saat").agg(F.count("*").alias("anomali"))
             .orderBy(F.desc("anomali")))


def t2_kayip():
    """Sensör başına veri kaybı: olay sayısı ÷ sensörlerin ortanca olay sayısı."""
    t = spark.read.format("delta").load(TABLO)
    s = spark.read.option("header", True).option("inferSchema", True).csv(BOYUT)
    sayim = t.groupBy("sensor_id").agg(F.count("*").alias("olay"),
                                         F.sum(F.when(F.col("titresim") > TITRESIM_ESIK, 1).otherwise(0)).alias("anomali"))
    ortanca = sayim.agg(F.expr("percentile_approx(olay, 0.5)")).first()[0]
    return (sayim.join(s, "sensor_id")
                 .withColumn("kayip_orani", F.round(1 - F.col("olay") / F.lit(ortanca), 4))
                 .orderBy(F.desc("kayip_orani")))


def plan_yaz(df, dosya):
    p = df._jdf.queryExecution().explainString(
        spark._jvm.org.apache.spark.sql.execution.ExplainMode.fromString("formatted"))
    open(f"{KANIT}/{dosya}", "w", encoding="utf-8").write(p)
    return p


print(plan_yaz(t2_anomali(), "explain-1.txt"))
plan_yaz(t1(), "explain-2.txt")


def csv_yaz(df, dosya):
    satirlar = df.collect()                       # sonuçlar küçük (≤ 200 satır) — collect güvenli
    with open(f"{KANIT}/{dosya}", "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(df.columns)
        for r in satirlar:
            w.writerow(list(r))
    return satirlar


r1 = csv_yaz(t1(), "sonuc_t1_bolge_saat.csv")
r2 = csv_yaz(t2_anomali(), "sonuc_t2_anomali_model_saat.csv")
r3 = csv_yaz(t2_kayip(), "sonuc_t2_sensor_kayip.csv")
t1().write.format("delta").mode("overwrite").save(SONUC + "_t1")
t2_kayip().write.format("delta").mode("overwrite").save(SONUC + "_sensor")

# Bulgu sayıları (rapordaki cümleler bunlardan yazılır)
for r in r2[:3]:
    olcum_yaz("8", "Z10", f"anomali_{r['model']}_saat{r['tr_saat']:02d}", r["anomali"], "olay", aciklama="T2 en yoğun model×saat")
toplam_anomali = sum(r["anomali"] for r in r2)
olcum_yaz("8", "Z10", "anomali_toplam", toplam_anomali, "olay", aciklama=f"titresim > {TITRESIM_ESIK}")
for r in r3[:5]:
    olcum_yaz("8", "Z10", f"kayip_{r['sensor_id']}", 100 * r["kayip_orani"], "%", aciklama=f"model {r['model']}, {r['olay']} olay")
genlik = {}
for r in r1:
    genlik.setdefault(r["bolge"], []).append(r["ort_sicaklik"])
for b, v in sorted(genlik.items()):
    olcum_yaz("8", "Z10", f"gunluk_genlik_{b.replace(' ', '_')}", max(v) - min(v), "°C",
              aciklama=f"saatlik ortalamaların en yükseği − en düşüğü (min {min(v)}, max {max(v)})")

# ── 5. Performans kararı (Z5): broadcast ↔ sort-merge join ─────────────────
if a.olcum:
    spark.conf.set("spark.sql.adaptive.enabled", "false")   # AQE'nin çalışma anında stratejiyi değiştirmesini kapat
    for ad, esik in [("sortmerge", -1), ("broadcast", 10 * 1024 * 1024)]:
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", esik)
        plan = plan_yaz(t2_anomali(), f"explain-join-{ad}.txt")
        strateji = "BroadcastHashJoin" if "BroadcastHashJoin" in plan else ("SortMergeJoin" if "SortMergeJoin" in plan else "?")
        exch = sum(1 for l in plan.splitlines() if "Exchange (" in l and not l.startswith("("))
        med, eniyi, s = olc(lambda: t2_anomali().collect(), tekrar=5)
        olcum_yaz("8", "Z5", f"join_{ad}_sure", med, "s", tekrar=5,
                  aciklama=f"{strateji}, plan {exch} Exchange; en iyi {eniyi:.2f} s; tümü {[round(x,2) for x in s]}")
    # Tüm tablo üzerinde join (filtre yok) — büyük taraf da shuffle edilince fark büyür
    def tam_join():
        t = spark.read.format("delta").load(TABLO).select("sensor_id", "sicaklik")
        s = spark.read.option("header", True).option("inferSchema", True).csv(BOYUT).select("sensor_id", "model")
        return t.join(s, "sensor_id").groupBy("model").agg(F.avg("sicaklik")).collect()
    for ad, esik in [("sortmerge", -1), ("broadcast", 10 * 1024 * 1024)]:
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", esik)
        med, eniyi, s = olc(tam_join, tekrar=3)
        olcum_yaz("8", "Z5", f"tam_join_{ad}_sure", med, "s", tekrar=3, aciklama=f"filtresiz join; en iyi {eniyi:.2f} s")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", 10 * 1024 * 1024)
    spark.conf.set("spark.sql.adaptive.enabled", "true")

print("Delta sürümleri:")
spark.sql(f"DESCRIBE HISTORY delta.`{TABLO}`").select("version", "timestamp", "operation").show(truncate=False)

if a.bekle:
    print(f"⏸  Spark UI açık: http://localhost:4040 — {a.bekle} s bekleniyor (Ctrl+C ile çık)")
    time.sleep(a.bekle)
spark.stop()
