# -*- coding: utf-8 -*-
"""AKIŞ HATTI (Z8) — Kafka → Spark Structured Streaming → uyarı + bölge eğilimi.

  # terminal 1: üretici
  docker compose exec araclar python araclar/uretici.py --grup G231210009 --sablon iot --hiz 50
  # terminal 2: akış işi
  docker compose exec spark spark-submit is/akis_is.py                      # konsola yazar (geliştirme)
  docker compose exec spark spark-submit is/akis_is.py --cikti delta        # Delta + (varsa) MongoDB

Akış soruları (senaryo kartı: uyarı ≤ 120 s, %15 geç veri ≤ 2 dk, HİÇBİR olay kaybolmamalı):
  A1 (eşik)   Hangi sensör son 10 dakikada normalin dışına çıktı?
              → kayan pencere 10 dk / 1 dk adım, sensör başına titreşim > 1,0 g olan FARKLI ölçümlerin oranı ≥ %5 (ve en az 3)
              → update kipi: sonuç her 10 sn'lik tetikte yenilenir → uyarı olaydan ~10–20 sn sonra çıkar (≤ 120 s)
  A2 (eğilim) Bölgelerin dakikalık ortalama sıcaklığı ve olay sayısı nasıl seyrediyor?
              → sabit pencere 1 dk, tekrar ayıklama (watermark'lı dropDuplicates, bütün alanlar) + watermark
              → append kipi: pencere ancak watermark geçince KESİN sonuçla bir kez yazılır (Delta)

Watermark: varsayılan 2 dk 30 sn = kartın en fazla 2 dk geç verisi + 30 sn pay (Kafka/üretici gecikmesi).
Ödünleşim: kayıp 0 olsun diye A2'nin kesin sonucu pencere sonundan ~2,5 dk sonra gelir (120 s'yi aşar);
120 s'lik uyarı sınırını A1 (update kipi, erken ve sonradan düzeltilen sonuç) karşılar.

Teslim garantisi (--cikti delta):
  • Kafka ofsetleri checkpoint'te (s3a://islenmis/_checkpoint/...) → yeniden başlayınca kaldığı yerden okur
  • A2: Delta sink her mikro-yığını tek commit yazar; aynı yığın yeniden işlenirse Delta onu tanır (idempotent)
  • A1: foreachBatch içinde Delta'ya txnAppId/txnVersion ile, MongoDB'ye _id = sensör|pencere ile upsert → idempotent
  • Üreticinin bilerek tekrarladığı olaylar: A2'de watermark'lı dropDuplicates (bütün alanlar), A1'de collect_set (farklı ölçüm sayısı)
  ⇒ uçtan uca tam bir kez (exactly-once) — deneyler/yeniden_baslatma.sh bunu ölçer.
"""
import argparse
from pyspark.sql import functions as F
from ortak_proje import SEMA_DDL, TITRESIM_ESIK, spark_ac

ap = argparse.ArgumentParser()
ap.add_argument("--cikti", default="konsol", choices=["konsol", "delta"])
ap.add_argument("--konu", default="sensorler")
ap.add_argument("--etiket", default="ana", help="çıktı ve checkpoint klasörlerinin adı (deneyleri ayırmak için)")
ap.add_argument("--watermark", default="2 minutes 30 seconds")
ap.add_argument("--baslangic", default="earliest", choices=["earliest", "latest"],
                help="İLK çalıştırmada nereden okunsun; sonraki çalıştırmalar checkpoint'ten devam eder")
ap.add_argument("--mongo", action="store_true", help="A1 uyarılarını MongoDB'ye de yaz (--profile servis açık olmalı)")
a = ap.parse_args()

spark = spark_ac(f"akis-iot-{a.etiket}", **{"spark.sql.shuffle.partitions": "4"})
CIKTI = f"s3a://tablolar/akis_{a.etiket}"
CP = f"s3a://islenmis/_checkpoint/akis_{a.etiket}"

ham = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:29092")
       .option("subscribe", a.konu)
       .option("startingOffsets", a.baslangic)
       .option("failOnDataLoss", "true")          # saklama süresi yüzünden ofset kaybolursa SESSİZCE atlama
       .load())

olaylar = (ham.select(F.from_json(F.col("value").cast("string"), SEMA_DDL).alias("o"),
                      F.col("timestamp").alias("kafka_zamani"))
              .select("o.*", "kafka_zamani")
              .withColumn("olay_zamani", F.to_timestamp("olay_zamani"))
              .filter(F.col("sensor_id").isNotNull() & F.col("olay_zamani").isNotNull()))   # kirli kayıt: at

# ── A1: anomali uyarısı (update) ───────────────────────────────────────────
# Eşik ORAN olarak: sağlıklı sensörde anomali oranı ~%0,3 (toplu veriden, sonuc_t2_sensor_kayip.csv);
# mutlak sayı ölçekle şişer (kartın hızında sensör başına 10 dk'da ~180.000 ölçüm × %0,3 ≈ 540 "anomali").
ANOMALI_ORAN_ESIK = 0.05
a1 = (olaylar.withWatermark("olay_zamani", a.watermark)
      .groupBy(F.window("olay_zamani", "10 minutes", "1 minute").alias("pencere"), "sensor_id")
      .agg(F.size(F.collect_set(F.when(F.col("titresim") > TITRESIM_ESIK, F.col("olay_zamani")))).alias("anomali"),
           F.count("*").alias("olay"),
           F.max("sicaklik").alias("en_yuksek_sicaklik"),
           F.max("kafka_zamani").alias("son_kafka_zamani"))
      .withColumn("anomali_orani", F.round(F.col("anomali") / F.col("olay"), 4))
      .filter((F.col("anomali") >= 3) & (F.col("anomali_orani") >= ANOMALI_ORAN_ESIK))
      .select(F.col("pencere.start").alias("bas"), F.col("pencere.end").alias("bit"), "sensor_id", "anomali",
              "olay", "anomali_orani", "en_yuksek_sicaklik", "son_kafka_zamani"))

# ── A2: bölge eğilimi (append, tekrarsız) ──────────────────────────────────
a2 = (olaylar.withWatermark("olay_zamani", a.watermark)
      .dropDuplicates(["sensor_id", "olay_zamani", "bolge", "sicaklik", "nem", "titresim"])
      .groupBy(F.window("olay_zamani", "1 minute").alias("pencere"), "bolge")
      .agg(F.count("*").alias("olay"), F.round(F.avg("sicaklik"), 2).alias("ort_sicaklik"))
      .select(F.col("pencere.start").alias("bas"), F.col("pencere.end").alias("bit"), "bolge", "olay", "ort_sicaklik"))

if a.cikti == "konsol":
    q1 = (a1.writeStream.outputMode("update").format("console").option("truncate", False)
            .queryName("A1_uyari").trigger(processingTime="10 seconds").start())
    q2 = (a2.writeStream.outputMode("append").format("console").option("truncate", False)
            .queryName("A2_bolge").trigger(processingTime="10 seconds").start())
else:
    def a1_yaz(df, batch_id):
        df = df.withColumn("uyari_zamani", F.current_timestamp()).withColumn("batch_id", F.lit(batch_id))
        df.persist()
        # Delta: aynı (txnAppId, txnVersion) ikinci kez gelirse Delta yazmayı atlar → idempotent
        (df.write.format("delta").mode("append")
           .option("txnAppId", f"akis_{a.etiket}_a1").option("txnVersion", batch_id).save(CIKTI + "_a1"))
        if a.mongo:
            from pyspark.sql import Row  # noqa
            satirlar = [r.asDict() for r in df.collect()]       # uyarılar az: sürücüden yazmak güvenli
            if satirlar:
                import pymongo
                db = pymongo.MongoClient("mongodb://mongo:27017")["iot"]
                db.uyari.bulk_write([pymongo.UpdateOne(
                    {"_id": f"{r['sensor_id']}|{r['bas'].isoformat()}"},
                    {"$set": r}, upsert=True) for r in satirlar])
        df.unpersist()

    q1 = (a1.writeStream.outputMode("update").foreachBatch(a1_yaz)
            .option("checkpointLocation", CP + "_a1").queryName("A1_uyari")
            .trigger(processingTime="10 seconds").start())
    q2 = (a2.writeStream.outputMode("append").format("delta")
            .option("checkpointLocation", CP + "_a2").queryName("A2_bolge")
            .trigger(processingTime="10 seconds").start(CIKTI + "_a2"))

def ilerleme_yaz():
    """Her 10 sn'de bir mikro-yığın istatistiği: girdi hızı, işleme hızı, yığın süresi (kırılma deneyleri için)."""
    import json, time
    son = {}
    while True:
        time.sleep(10)
        for q in spark.streams.active:
            p = q.lastProgress
            if p and son.get(q.name) != p["batchId"]:
                son[q.name] = p["batchId"]
                print("ILERLEME " + json.dumps({"sorgu": q.name, "yigin": p["batchId"], "satir": p["numInputRows"],
                      "girdi_hizi": round(p.get("inputRowsPerSecond") or 0, 1),
                      "isleme_hizi": round(p.get("processedRowsPerSecond") or 0, 1),
                      "yigin_ms": p["durationMs"].get("triggerExecution"),
                      "watermark": p.get("eventTime", {}).get("watermark")}), flush=True)


import threading
threading.Thread(target=ilerleme_yaz, daemon=True).start()
print(f"▶ akış işi çalışıyor · konu={a.konu} · watermark={a.watermark} · çıktı={a.cikti} · etiket={a.etiket}", flush=True)
spark.streams.awaitAnyTermination()
