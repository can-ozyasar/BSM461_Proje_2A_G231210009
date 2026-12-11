# -*- coding: utf-8 -*-
"""ADIM 6 · Dosya biçimi (Z2) ve nesne deposu düzeni (Z4).

  docker compose exec spark spark-submit is/a2_bicim.py

Ölçer (hepsi kanit/olcumler.csv'ye):
  1. JSON → Parquet: toplam boyut ve aynı sorgunun iki biçimdeki süresi (ısınma + 3 tekrar, ortanca)
  2. Üç kodek (snappy, zstd, gzip): boyut, yazma süresi, okuma (sorgu) süresi
  3. S3 düzeni: bölümsüz / partitionBy("tarih") / repartition("tarih").partitionBy("tarih")
     → dosya sayısı, ortalama dosya boyutu, tek gün sorgusunun süresi (PartitionFilters)
"""
import time
from pyspark.sql import functions as F
from ortak_proje import HAM, ISLENMIS, KANIT, SEMA, olc, olcum_yaz, s3_boyut, s3_sil, spark_ac

spark = spark_ac("a2-bicim")

# ── 0. Şema çıkarımı vs elle şema (H2) ─────────────────────────────────────
t0 = time.perf_counter(); spark.read.json(HAM).count(); cikarim = time.perf_counter() - t0
t0 = time.perf_counter(); spark.read.schema(SEMA).json(HAM).count(); elle = time.perf_counter() - t0
olcum_yaz("6", "Z2", "json_okuma_sema_cikarimli", cikarim, "s", aciklama="spark.read.json (tek tur)")
olcum_yaz("6", "Z2", "json_okuma_elle_sema", elle, "s", aciklama="spark.read.schema(SEMA).json (tek tur)")

ham = (spark.read.schema(SEMA).json(HAM)
       .withColumn("olay_zamani", F.to_timestamp("olay_zamani")))   # tarih: klasör adından (tarih=…)

# ── 1–2. Kodekler ──────────────────────────────────────────────────────────
json_bayt, json_dosya = s3_boyut(spark, HAM)
olcum_yaz("6", "Z2", "json_boyut", json_bayt, "bayt", aciklama=f"{json_dosya} dosya")


def sorgu(df):
    # Örnek analitik sorgu: bölge başına ortalama sıcaklık ve anomali sayısı (iki sütun + filtre)
    return (df.filter(F.col("titresim") > 1.0).groupBy("bolge")
              .agg(F.count("*").alias("n"), F.avg("sicaklik")).collect())


med, eniyi, s = olc(lambda: sorgu(spark.read.schema(SEMA).json(HAM)))
olcum_yaz("6", "Z2", "sorgu_json", med, "s", tekrar=3, aciklama=f"ortanca; en iyi {eniyi:.2f} s; tümü {[round(x,2) for x in s]}")

sonuc = {}
ham.count()   # ısınma: ilk kodeğin soğuk S3/JIT bedelini tek başına ödememesi için
for kodek in ["snappy", "zstd", "gzip"]:
    yol = f"{ISLENMIS}/bicim_{kodek}"
    yazma_sureleri = []
    for _ in range(3):
        t0 = time.perf_counter()
        ham.write.mode("overwrite").option("compression", kodek).partitionBy("tarih").parquet(yol)
        yazma_sureleri.append(time.perf_counter() - t0)
    yazma_sureleri.sort()
    yazma = yazma_sureleri[1]   # 3 tekrarın ortancası
    bayt, dosya = s3_boyut(spark, yol)
    med, eniyi, s = olc(lambda: sorgu(spark.read.parquet(yol)))
    sonuc[kodek] = (bayt, yazma, med)
    olcum_yaz("6", "Z2", f"parquet_{kodek}_boyut", bayt, "bayt", aciklama=f"{dosya} dosya")
    olcum_yaz("6", "Z2", f"parquet_{kodek}_yazma", yazma, "s", tekrar=3, aciklama=f"JSON okuma + dönüştürme dahil; ortanca, en iyi {yazma_sureleri[0]:.2f} s")
    olcum_yaz("6", "Z2", f"sorgu_parquet_{kodek}", med, "s", tekrar=3, aciklama=f"ortanca; en iyi {eniyi:.2f} s")
    olcum_yaz("6", "Z2", f"json_parquet_oran_{kodek}", json_bayt / bayt, "kat", aciklama="JSON boyutu ÷ Parquet boyutu")

# Sütun seçimi (projection) etkisi: aynı Parquet'te SELECT * ile yalnızca 3 sütun
yol = f"{ISLENMIS}/bicim_zstd"
med_tum, _, _ = olc(lambda: spark.read.parquet(yol).foreach(lambda r: None), tekrar=3)
med_3, _, _ = olc(lambda: spark.read.parquet(yol).select("bolge", "sicaklik", "titresim").foreach(lambda r: None), tekrar=3)
olcum_yaz("6", "Z2", "parquet_tum_sutun_tarama", med_tum, "s", tekrar=3, aciklama="SELECT * (zstd)")
olcum_yaz("6", "Z2", "parquet_3_sutun_tarama", med_3, "s", tekrar=3, aciklama="3 sütun (zstd)")

# ── 3. S3 düzeni (Z4) ──────────────────────────────────────────────────────
tek_gun = ham.select(F.max("tarih")).first()[0]
duzenler = {
    "bolumsuz": lambda w: w,
    "tarih": lambda w: w.partitionBy("tarih"),
}
for ad, fn in duzenler.items():
    yol = f"{ISLENMIS}/duzen_{ad}"
    fn(ham.write.mode("overwrite").option("compression", "zstd")).parquet(yol)
for ad, df in {"tarih_tek_dosya": ham.repartition("tarih")}.items():
    yol = f"{ISLENMIS}/duzen_{ad}"
    df.write.mode("overwrite").option("compression", "zstd").partitionBy("tarih").parquet(yol)

for ad in ["bolumsuz", "tarih", "tarih_tek_dosya"]:
    yol = f"{ISLENMIS}/duzen_{ad}"
    bayt, dosya = s3_boyut(spark, yol)
    olcum_yaz("6", "Z4", f"duzen_{ad}_dosya_sayisi", dosya, "dosya")
    olcum_yaz("6", "Z4", f"duzen_{ad}_ort_dosya", bayt / max(dosya, 1) / 1e6, "MB")
    if ad == "bolumsuz":
        q = lambda: spark.read.parquet(yol).filter(F.to_date("olay_zamani") == F.lit(tek_gun)).count()
    else:
        q = lambda: spark.read.parquet(yol).filter(F.col("tarih") == F.lit(tek_gun)).count()
    med, eniyi, _ = olc(q)
    olcum_yaz("6", "Z4", f"duzen_{ad}_tek_gun_sorgu", med, "s", tekrar=3, aciklama=f"tarih = {tek_gun}; en iyi {eniyi:.2f} s")

# Bölüm budamanın kanıtı: PartitionFilters
plan = spark.read.parquet(f"{ISLENMIS}/duzen_tarih_tek_dosya").filter(F.col("tarih") == F.lit(tek_gun)) \
            .select("sensor_id", "sicaklik")._jdf.queryExecution().explainString(
                spark._jvm.org.apache.spark.sql.execution.ExplainMode.fromString("formatted"))
open(f"{KANIT}/explain-0-bolum-budama.txt", "w").write(plan)
print(plan[:1500])

# Deneme klasörlerini sil (yalnızca seçilen düzen kalsın — yer kazanmak için)
for k in ["snappy", "gzip"]:
    s3_sil(spark, f"{ISLENMIS}/bicim_{k}")
for ad in ["bolumsuz", "tarih"]:
    s3_sil(spark, f"{ISLENMIS}/duzen_{ad}")
print("✓ a2_bicim bitti")
spark.stop()
