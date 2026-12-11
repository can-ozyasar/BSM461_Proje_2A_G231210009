# -*- coding: utf-8 -*-
"""ADIM 11 · Akış deneylerinin ÖLÇÜM tarafı: Kafka'ya giden ile Delta çıktısını karşılaştırır.

  spark-submit is/akis_olc.py --konu <konu> --etiket <etiket> --watermark-sn 150 --ad <ölçüm adı> [--gonderilen N]

  • Kafka'daki kayıt (tekrarlar dahil) ve tekil olay sayısı (bütün alanlar aynıysa tekrar)
  • Yalnızca KAPANMIŞ pencereler karşılaştırılır: pencere sonu ≤ (en büyük olay zamanı − watermark)
    (açık pencereler henüz yazılmadı; onları "kayıp" saymak yanlış olurdu)
  • sayıma girmeyen = Kafka'daki tekil olay − A2 çıktısındaki toplam (kapalı pencerelerde)
  • A2 çıktısında aynı (pencere, bölge) iki kez var mı? → yeniden başlatmada çift yazım testi
"""
import argparse
from pyspark.sql import functions as F
from ortak_proje import SEMA_DDL, olcum_yaz, spark_ac

ap = argparse.ArgumentParser()
ap.add_argument("--konu", required=True); ap.add_argument("--etiket", required=True)
ap.add_argument("--watermark-sn", type=int, default=150); ap.add_argument("--ad", required=True)
ap.add_argument("--gonderilen", type=int, default=0, help="üreticinin yazdığı 'toplam N olay'")
a = ap.parse_args()
spark = spark_ac("akis-olc")

k = (spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka:29092")
     .option("subscribe", a.konu).option("startingOffsets", "earliest").load())
o = (k.select(F.from_json(F.col("value").cast("string"), SEMA_DDL).alias("o"), F.col("timestamp").alias("kz"))
      .select("o.*", "kz").withColumn("olay_zamani", F.to_timestamp("olay_zamani")))
kayit = o.count()
gecerli = o.filter(F.col("sensor_id").isNotNull() & F.col("olay_zamani").isNotNull())
tekil = gecerli.dropDuplicates(["sensor_id", "olay_zamani", "bolge", "sicaklik", "nem", "titresim"])
en_buyuk = tekil.agg(F.max("olay_zamani")).first()[0]
sinir = F.lit(en_buyuk) - F.expr(f"INTERVAL {a.watermark_sn} SECONDS")
gec = tekil.filter((F.col("kz").cast("double") - F.col("olay_zamani").cast("double")) > 20).count()

cikti = spark.read.format("delta").load(f"s3a://tablolar/akis_{a.etiket}_a2")
kapali = cikti.filter(F.col("bit") <= sinir)
cikti_toplam = kapali.agg(F.sum("olay")).first()[0] or 0
pencere_ilk = kapali.agg(F.min("bas")).first()[0]
pencere_son = kapali.agg(F.max("bit")).first()[0]
beklenen = tekil.filter((F.col("olay_zamani") >= F.lit(pencere_ilk)) & (F.col("olay_zamani") < F.lit(pencere_son))).count() \
    if pencere_ilk else 0
cift = kapali.groupBy("bas", "bolge").count().filter("count > 1").count()

kacan = beklenen - cikti_toplam
olcum_yaz("11", "Z8", f"{a.ad}_gonderilen_uretici", a.gonderilen, "olay", aciklama="üreticinin 'toplam' satırı (tekrar hariç)")
olcum_yaz("11", "Z8", f"{a.ad}_kafka_kayit", kayit, "kayıt", aciklama="tekrarlar dahil")
olcum_yaz("11", "Z8", f"{a.ad}_kafka_tekrar", gecerli.count() - tekil.count(), "kayıt")
olcum_yaz("11", "Z8", f"{a.ad}_gec_gelen", gec, "olay", aciklama="Kafka'ya olay zamanından > 20 s sonra ulaşan")
olcum_yaz("11", "Z8", f"{a.ad}_kapali_pencere_beklenen", beklenen, "olay", aciklama=f"{pencere_ilk} – {pencere_son}")
olcum_yaz("11", "Z8", f"{a.ad}_kapali_pencere_sayilan", cikti_toplam, "olay")
olcum_yaz("11", "Z8", f"{a.ad}_sayima_girmeyen", kacan, "olay",
          aciklama=f"%{100*kacan/beklenen:.2f}" if beklenen else "kapalı pencere yok")
olcum_yaz("11", "Z8", f"{a.ad}_cift_yazilan_pencere", cift, "pencere", aciklama="aynı (pencere, bölge) birden çok kez")
spark.stop()
