#!/usr/bin/env bash
# ADIM 10.4 · Atomik yazma deneyi (Z7): Delta ve çıplak Parquet'e yazarken işi yarıda öldür.
#   ./deneyler/kesme_deneyi.sh [kesme_saniyesi]     (varsayılan 25 s)
# Çıktı: kanit/kesme-deneyi.txt
set -u
cd "$(dirname "$0")/.."
KES=${1:-25}
OUT=kanit/kesme-deneyi.txt
: > "$OUT"
# önceki deneylerin kalıntılarını sil: sayımlar yalnızca bu çalıştırmayı göstersin
docker compose exec -T araclar python -c "
import sys; sys.path.insert(0,'/kit/araclar'); from ortak import s3
c=s3()
for kova, onek in [('tablolar','iot_kesme/'),('islenmis','iot/kesme_parquet/')]:
    for sy in c.get_paginator('list_objects_v2').paginate(Bucket=kova, Prefix=onek):
        ks=[{'Key':o['Key']} for o in sy.get('Contents',[])]
        if ks: c.delete_objects(Bucket=kova, Delete={'Objects':ks})"
for H in delta parquet; do
  echo "=== $H: ilk tam sürüm yazılıyor ===" | tee -a "$OUT"
  docker compose exec -T spark spark-submit is/a4_kesme_yaz.py --hedef $H --kur 2>&1 | grep -E "YAZMA|Error" | tee -a "$OUT"
  docker compose exec -T spark spark-submit is/a4_kesme_yaz.py --hedef $H --oku 2>&1 | grep "OKUMA" | tee -a "$OUT"
  echo "=== $H: üzerine yazma başlıyor, ${KES} s sonra süreç öldürülecek ===" | tee -a "$OUT"
  docker compose exec -T spark spark-submit is/a4_kesme_yaz.py --hedef $H 2>&1 | grep -E "YAZMA|Exception" | tee -a "$OUT" &
  sleep "$KES"
  # Ctrl+C'nin karşılığı: spark-submit sürecini (sürücü JVM) öldür
  if docker compose exec -T spark pgrep -f "a4_kesme_yaz.py --hedef $H" >/dev/null; then
    docker compose exec -T spark pkill -9 -f "a4_kesme_yaz.py --hedef $H"; echo "$(date +%H:%M:%S) yazma SÜRERKEN süreç öldürüldü" | tee -a "$OUT"
  else
    echo "⚠️  yazma ${KES} s dolmadan bitmiş — kesme süresini kısaltın: ./deneyler/kesme_deneyi.sh 10" | tee -a "$OUT"
  fi
  wait
  echo "=== $H: kesmeden sonra okuma ===" | tee -a "$OUT"
  docker compose exec -T spark spark-submit is/a4_kesme_yaz.py --hedef $H --oku 2>&1 | grep "OKUMA" | tee -a "$OUT"
  echo | tee -a "$OUT"
done
echo "Delta günlüğü:" | tee -a "$OUT"
docker compose exec -T araclar python -c "
import sys; sys.path.insert(0,'/kit/araclar'); from ortak import s3
c=s3(); r=c.list_objects_v2(Bucket='tablolar', Prefix='iot_kesme/', MaxKeys=1000)
print('iot_kesme/ altında', r.get('KeyCount'), 'nesne;', sum(1 for o in r.get('Contents',[]) if '_delta_log' in o['Key'] and o['Key'].endswith('.json')), 'commit dosyası')
r=c.list_objects_v2(Bucket='islenmis', Prefix='iot/kesme_parquet/')
print('kesme_parquet/ altında', r.get('KeyCount'), 'nesne')" | tee -a "$OUT"
