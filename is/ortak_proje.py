# -*- coding: utf-8 -*-
"""Projenin Spark işlerinin ortak yardımcıları (Şablon 3 · IoT).

Bütün ölçümler kanit/olcumler.csv dosyasına aynı biçimde eklenir:
  zaman, adim, bilesen, olcum, deger, birim, tekrar, aciklama
Raporda yazılan her sayı bu dosyadan gelmelidir (yönerge 9.4: ölçülmeyen sayı = o bileşen sıfır).
"""
import csv, fcntl, os, statistics, time
from datetime import datetime

from pyspark.sql import SparkSession, types as T

SABLON = "iot"
KONU = "sensorler"
HAM = "s3a://ham/iot/"
BOYUT = "s3a://ham/boyut/iot/sensorler.csv"
ISLENMIS = "s3a://islenmis/iot"          # Parquet denemeleri ve toplu sonuçlar
TABLO = "s3a://tablolar/iot"             # Delta: temiz olay tablosu
KARANTINA = "s3a://tablolar/iot_karantina"
KANIT = "/kit/kanit"
OLCUM_CSV = os.path.join(KANIT, "olcumler.csv")

# Ham JSON şeması elle verilir: çıkarım (inferSchema) tüm veriyi bir kez fazladan okur (H2).
SEMA = T.StructType([
    T.StructField("olay_zamani", T.StringType()),
    T.StructField("sensor_id", T.StringType()),
    T.StructField("bolge", T.StringType()),
    T.StructField("sicaklik", T.DoubleType()),
    T.StructField("nem", T.DoubleType()),
    T.StructField("titresim", T.DoubleType()),
])
SEMA_DDL = "olay_zamani STRING, sensor_id STRING, bolge STRING, sicaklik DOUBLE, nem DOUBLE, titresim DOUBLE"

# Anomali tanımı: normal titreşim ~0,2 ± 0,05 g; 1,0 g normalin 16 standart sapma üstü.
# (Eşik verinin dağılımından seçildi: bkz. a1_tani.py çıktısındaki yüzdelikler.)
TITRESIM_ESIK = 1.0


def spark_ac(ad, **ayar):
    b = (SparkSession.builder.appName(ad)
         .config("spark.hadoop.fs.s3a.change.detection.mode", "none")
         .config("spark.hadoop.fs.s3a.change.detection.version.required", "false"))
    for k, v in ayar.items():
        b = b.config(k, v)
    s = b.getOrCreate()
    s.sparkContext.setLogLevel("WARN")
    return s


def olcum_yaz(adim, bilesen, olcum, deger, birim, tekrar=1, aciklama=""):
    os.makedirs(KANIT, exist_ok=True)
    with open(OLCUM_CSV, "a+", newline="", encoding="utf-8") as f:
        fcntl.flock(f, fcntl.LOCK_EX)
        f.seek(0, os.SEEK_END)
        yeni = f.tell() == 0
        w = csv.writer(f)
        if yeni:
            w.writerow(["zaman", "adim", "bilesen", "olcum", "deger", "birim", "tekrar", "aciklama"])
        if isinstance(deger, float):
            deger = round(deger, 4)
        w.writerow([datetime.now().isoformat(timespec="seconds"), adim, bilesen, olcum, deger, birim, tekrar, aciklama])
        f.flush()
        fcntl.flock(f, fcntl.LOCK_UN)
    print(f"  📏 {bilesen} · {olcum}: {deger} {birim}" + (f"  (n={tekrar})" if tekrar > 1 else ""))


def olc(fonk, tekrar=3, isinma=True):
    """fonk'u (isteğe bağlı bir ısınma turundan sonra) `tekrar` kez çalıştırır.
    Döner: (ortanca, en_iyi, süreler). H01-detay ölçüm ölçütü: ≥3 tekrar, en iyi + ortanca, ısınma ayrı."""
    if isinma:
        fonk()
    sureler = []
    for _ in range(tekrar):
        t0 = time.perf_counter()
        fonk()
        sureler.append(time.perf_counter() - t0)
    return statistics.median(sureler), min(sureler), sureler


def s3_boyut(spark, yol):
    """Bir S3 klasöründeki veri dosyalarının toplam bayt ve dosya sayısı (_delta_log, _SUCCESS hariç)."""
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(p):
        return 0, 0
    it = fs.listFiles(p, True)
    bayt = sayi = 0
    while it.hasNext():
        f = it.next()
        ad = f.getPath().toString()
        if "/_delta_log/" in ad or "/_temporary/" in ad or ad.rsplit("/", 1)[-1].startswith(("_", ".")):
            continue
        bayt += f.getLen()
        sayi += 1
    return bayt, sayi


def s3_sil(spark, yol):
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(yol)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    if fs.exists(p):
        fs.delete(p, True)


def donanim():
    """Ölçümlerin hangi makinede alındığı (H01-detay ölçütü 5)."""
    try:
        cekirdek = os.cpu_count()
        with open("/proc/meminfo") as f:
            ram = int(f.readline().split()[1]) / 1024 / 1024
        return f"{cekirdek} çekirdek, {ram:.1f} GB RAM (kapsayıcının gördüğü)"
    except Exception:
        return "bilinmiyor"
