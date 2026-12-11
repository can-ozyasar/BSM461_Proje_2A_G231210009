#!/usr/bin/env bash
# Deney betiklerinin ortak fonksiyonları. Doğrudan çalıştırılmaz; diğer betikler "source" eder.
set -u
cd "$(dirname "${BASH_SOURCE[0]}")/.."
GRUP=${GRUP:-G231210009}
BOLUM=${BOLUM:-12}          # Kafka konu bölüm sayısı (gerekçe: rapor 8. bölüm)
KB=/opt/kafka/bin

konu_kur() {   # konu_kur <konu> : sil + BOLUM bölümle yeniden oluştur
  docker compose exec -T kafka $KB/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic "$1" >/dev/null 2>&1 || true
  sleep 3
  docker compose exec -T kafka $KB/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic "$1" --partitions "$BOLUM" --replication-factor 1
}

cikti_temizle() {   # cikti_temizle <etiket> : önceki deneyin çıktı ve checkpoint'ini sil
  docker compose exec -T araclar python - "$1" <<'PY'
import sys; sys.path.insert(0, "/kit/araclar"); from ortak import s3
c, e = s3(), sys.argv[1]
for kova, onek in [("tablolar", f"akis_{e}_"), ("islenmis", f"_checkpoint/akis_{e}_")]:
    for s in c.get_paginator("list_objects_v2").paginate(Bucket=kova, Prefix=onek):
        ks = [{"Key": o["Key"]} for o in s.get("Contents", [])]
        if ks: c.delete_objects(Bucket=kova, Delete={"Objects": ks})
print("temizlendi:", e)
PY
}

akis_baslat() {   # akis_baslat <konu> <etiket> <watermark> <günlük dosyası> [ek seçenekler]
  local konu=$1 et=$2 wm=$3 log=$4; shift 4
  docker compose exec -T spark spark-submit is/akis_is.py --cikti delta --konu "$konu" --etiket "$et" --watermark "$wm" "$@" > "$log" 2>&1 &
  for _ in $(seq 1 90); do grep -q "akış işi çalışıyor" "$log" 2>/dev/null && break; sleep 2; done
  sleep 15   # ilk mikro-yığınların başlaması için
  echo "$(date +%H:%M:%S) akış işi başladı ($et)"
}

akis_durdur() {   # akis_durdur <etiket>  (Ctrl+C / çökme benzetimi: süreci öldür)
  docker compose exec -T spark pkill -9 -f "akis_is.py.*--etiket $1 " || docker compose exec -T spark pkill -9 -f "akis_is.py.*--etiket $1"
  sleep 3
  echo "$(date +%H:%M:%S) akış işi durduruldu ($1)"
}

uretici() {   # uretici <konu> <saniye> [ek seçenekler] → son satırdaki "toplam N" sayısını yazdırır
  local konu=$1 sn=$2; shift 2
  docker compose exec -T araclar python araclar/uretici.py --grup "$GRUP" --sablon iot --hiz 50 --sure "$sn" --konu "$konu" "$@" 2>&1 \
    | tee -a /tmp/uretici.log | grep "toplam" | tr -dc '0-9'
}
