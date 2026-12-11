# -*- coding: utf-8 -*-
"""ADIM 10 · Tablo biçimi (Z7): ikinci yazma, DESCRIBE HISTORY, zaman yolculuğu.

  docker compose exec spark spark-submit is/a4_delta.py      (önce toplu_is.py çalışmış olmalı)

İkinci yazma = DÜZELTME: fiziksel olarak imkânsız sıcaklıklar (> 70 °C, H/W arızası) tabloda
tutulur ama "supheli" olarak işaretlenir (UPDATE). Sonra eski sürüm versionAsOf ile okunur.
"""
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from ortak_proje import KANIT, TABLO, olcum_yaz, spark_ac

spark = spark_ac("a4-delta")
dt = DeltaTable.forPath(spark, TABLO)
tablo = dt.toDF()
if "supheli" not in tablo.columns:
    # şema değişikliği bilinçli: yeni sütun mergeSchema ile eklenir (eski satırlar null okur)
    (tablo.limit(0).withColumn("supheli", F.lit(None).cast("boolean"))
          .write.format("delta").mode("append").option("mergeSchema", "true").save(TABLO))
    dt = DeltaTable.forPath(spark, TABLO)
once = dt.history(1).select("version").first()[0]
dt.update(condition=F.col("sicaklik") > 70, set={"supheli": F.lit(True)})
sonra = dt.history(1).select("version").first()[0]

gecmis = spark.sql(f"DESCRIBE HISTORY delta.`{TABLO}`").select("version", "timestamp", "operation", "operationMetrics")
gecmis.show(truncate=60)
with open(f"{KANIT}/delta-history.txt", "w", encoding="utf-8") as f:
    for r in gecmis.collect():
        f.write(f"{r['version']}\t{r['timestamp']}\t{r['operation']}\t{dict(r['operationMetrics'] or {})}\n")

yeni = spark.read.format("delta").load(TABLO).filter("supheli = true").count()
eski = spark.read.format("delta").option("versionAsOf", once).load(TABLO)
eski_supheli = eski.filter("supheli = true").count() if "supheli" in eski.columns else 0
olcum_yaz("10", "Z7", "delta_surum_once", once, "sürüm")
olcum_yaz("10", "Z7", "delta_surum_sonra", sonra, "sürüm", aciklama="UPDATE supheli = true WHERE sicaklik > 70")
olcum_yaz("10", "Z7", "supheli_yeni_surum", yeni, "kayıt")
olcum_yaz("10", "Z7", "supheli_eski_surum_versionAsOf", eski_supheli, "kayıt", aciklama=f"versionAsOf {once}")
olcum_yaz("10", "Z7", "eski_surum_satir", eski.count(), "satır")
spark.stop()
