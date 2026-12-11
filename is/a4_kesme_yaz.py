# -*- coding: utf-8 -*-
"""ADIM 10.4 · Yarıda kesme deneyinin YAZAN tarafı. Tek başına değil, deneyler/kesme_deneyi.sh ile çalıştırın.

  spark-submit is/a4_kesme_yaz.py --hedef delta|parquet --kur    # ilk (tam) sürüm
  spark-submit is/a4_kesme_yaz.py --hedef delta|parquet          # üzerine yazma (yarıda kesilecek)
  spark-submit is/a4_kesme_yaz.py --hedef delta|parquet --oku    # kesmeden sonra tablo okunabiliyor mu?
"""
import argparse, time
from pyspark.sql import functions as F
from ortak_proje import HAM, SEMA, ISLENMIS, TABLO, spark_ac

ap = argparse.ArgumentParser()
ap.add_argument("--hedef", choices=["delta", "parquet"], required=True)
ap.add_argument("--kur", action="store_true")
ap.add_argument("--oku", action="store_true")
a = ap.parse_args()
yol = {"delta": TABLO + "_kesme", "parquet": ISLENMIS + "/kesme_parquet"}[a.hedef]
spark = spark_ac(f"kesme-{a.hedef}")

if a.oku:
    try:
        df = spark.read.format(a.hedef).load(yol)
        print(f"OKUMA SONUCU {a.hedef}: {df.count():,} satır".replace(",", "."))
    except Exception as e:
        print(f"OKUMA SONUCU {a.hedef}: HATA {type(e).__name__}: {str(e)[:200]}")
else:
    # Yazmayı yavaşlatmak için veri 4 kez çoğaltılır ve çok sayıda dosyaya bölünür
    df = spark.read.schema(SEMA).json(HAM)
    if not a.kur:
        df = df.crossJoin(spark.range(4)).drop("id")      # şema aynı kalsın (Delta şema denetimi)
    df = df.repartition(64)
    print(f"YAZMA BAŞLADI {a.hedef} {time.strftime('%H:%M:%S')}", flush=True)
    try:
        df.write.format(a.hedef).mode("overwrite").save(yol)
    except Exception as e:
        print(f"YAZMA HATASI {a.hedef}: {type(e).__name__}: {str(e)[:300]}", flush=True)
        raise
    print(f"YAZMA BİTTİ {a.hedef} {time.strftime('%H:%M:%S')}", flush=True)
spark.stop()
