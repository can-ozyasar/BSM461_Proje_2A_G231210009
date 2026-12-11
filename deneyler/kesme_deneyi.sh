#!/usr/bin/env bash
# ADIM 10.4 · Atomik yazma deneyi (Z7): Delta ve çıplak Parquet'e yazarken işi yarıda öldür.
#   ./deneyler/kesme_deneyi.sh
# Çıktı: kanit/kesme-deneyi.txt
set -u
cd "$(dirname "$0")/.."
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

s3_durum() {
  local kova=$1 onek=$2
  docker compose exec -T araclar python -c "
import sys; sys.path.insert(0,'/kit/araclar'); from ortak import s3
c=s3(); n=0; suc=0
for sy in c.get_paginator('list_objects_v2').paginate(Bucket='$kova', Prefix='$onek'):
    for o in sy.get('Contents',[]):
        n += 1
        if o['Key'].endswith('/_SUCCESS'): suc = 1
print(n, suc)"
}

for H in delta parquet; do
  if [ "$H" = "delta" ]; then KOVA=tablolar; ONEK=iot_kesme/; else KOVA=islenmis; ONEK=iot/kesme_parquet/; fi
  echo "=== $H: ilk tam sürüm yazılıyor ===" | tee -a "$OUT"
  docker compose exec -T spark spark-submit is/a4_kesme_yaz.py --hedef $H --kur 2>&1 | grep -E "YAZMA|Error" | tee -a "$OUT"
  docker compose exec -T spark spark-submit is/a4_kesme_yaz.py --hedef $H --oku 2>&1 | grep "OKUMA" | tee -a "$OUT"
  read -r BASLA_N _ < <(s3_durum "$KOVA" "$ONEK")
  echo "=== $H: üzerine yazma başlıyor (yazma aktifleşince süreç öldürülecek; başlangıç: $BASLA_N nesne) ===" | tee -a "$OUT"
  docker compose exec -T spark spark-submit is/a4_kesme_yaz.py --hedef $H 2>&1 | grep -E "YAZMA|Exception" | tee -a "$OUT" &
  BG=$!
  KESTI=0
  for _ in $(seq 1 240); do
    sleep 0.5
    if ! kill -0 "$BG" 2>/dev/null; then break; fi
    read -r ANLIK_N ANLIK_SUC < <(s3_durum "$KOVA" "$ONEK")
    if [ "$H" = "delta" ] && [ "${ANLIK_N:-0}" -ge $((BASLA_N + 4)) ]; then
      docker compose exec -T spark pkill -9 -f "a4_kesme_yaz.py --hedef $H" || true
      echo "$(date +%H:%M:%S) yazma SÜRERKEN süreç öldürüldü ($BASLA_N -> $ANLIK_N nesne)" | tee -a "$OUT"
      KESTI=1; break
    elif [ "$H" = "parquet" ] && [ "${ANLIK_N:-$BASLA_N}" -le $((BASLA_N / 2)) ]; then
      docker compose exec -T spark pkill -9 -f "a4_kesme_yaz.py --hedef $H" || true
      echo "$(date +%H:%M:%S) yazma SÜRERKEN süreç öldürüldü ($BASLA_N -> $ANLIK_N nesne, _SUCCESS=$ANLIK_SUC)" | tee -a "$OUT"
      KESTI=1; break
    fi
  done
  if [ "$KESTI" -eq 0 ]; then
    echo "⚠️  yazma kesilemeden bitti" | tee -a "$OUT"
  fi
  wait "$BG" 2>/dev/null || true
  echo "=== $H: kesmeden sonra okuma ===" | tee -a "$OUT"
  docker compose exec -T spark spark-submit is/a4_kesme_yaz.py --hedef $H --oku 2>&1 | grep "OKUMA" | tee -a "$OUT"
  echo | tee -a "$OUT"
done
echo "Delta günlüğü:" | tee -a "$OUT"
docker compose exec -T araclar python -c "
import sys; sys.path.insert(0,'/kit/araclar'); from ortak import s3
c=s3(); r=c.list_objects_v2(Bucket='tablolar', Prefix='iot_kesme/', MaxKeys=1000)
print('iot_kesme/ altında', r.get('KeyCount'), 'nesne;', sum(1 for o in r.get('Contents',[]) if '_delta_log' in o['Key'] and o['Key'].endswith('.json')), 'commit dosyası')
r=c.list_objects_v2(Bucket='islenmis', Prefix='iot/kesme_parquet/', MaxKeys=1000)
print('kesme_parquet/ altında', r.get('KeyCount'), 'nesne')" | tee -a "$OUT"
