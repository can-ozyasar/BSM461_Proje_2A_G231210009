# -*- coding: utf-8 -*-
"""Bir Delta tablosunun geçmişini yazdırır:  spark-submit is/delta_gecmis.py s3a://tablolar/<tablo>"""
import sys
from ortak_proje import spark_ac
spark = spark_ac("delta-gecmis")
spark.sql(f"DESCRIBE HISTORY delta.`{sys.argv[1]}`").select("version", "timestamp", "operation", "operationParameters").show(50, truncate=80)
spark.stop()
