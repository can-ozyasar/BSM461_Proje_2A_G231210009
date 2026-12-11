#!/usr/bin/env bash
# ADIM 14 · "Bu sistem nerede kırılır?" (Z11) — üç deney. Kanıt: kanit/kirilma-deneyi-*.txt
#   ./deneyler/kirilma_deneyi.sh kafka    # akış çalışırken tek Kafka düğümü 40 sn ölür
#   ./deneyler/kirilma_deneyi.sh s3       # toplu yazma sürerken nesne deposu durur
#   ./deneyler/kirilma_deneyi.sh tepe     # üretici kartın tepe yüküne zorlanır
#   ./deneyler/kirilma_deneyi.sh hepsi
source "$(dirname "$0")/ortak.sh"

kafka_deneyi() {
  local K=sensorler-kirilma E=kirilma
  echo "══ Kırılma 1 · tek Kafka düğümü ölür ══ ($(date +%H:%M:%S))"
  konu_kur $K; cikti_temizle $E
  akis_baslat $K $E "2 minutes 30 seconds" kanit/akis-kirilma.log
  docker compose exec -T araclar python araclar/uretici.py --grup "$GRUP" --sablon iot --hiz 50 --sure 180 --konu $K > kanit/kirilma-uretici.log 2>&1 &
  UP=$!
  sleep 50
  echo "$(date +%H:%M:%S) docker compose stop kafka"; docker compose stop kafka
  sleep 40
  echo "$(date +%H:%M:%S) docker compose start kafka"; docker compose start kafka
  for _ in $(seq 1 30); do docker compose ps kafka | grep -q healthy && break; sleep 2; done
  echo "$(date +%H:%M:%S) kafka yeniden sağlıklı"
  wait $UP; N=$(grep toplam kanit/kirilma-uretici.log | tr -dc '0-9'); echo "üretici gönderdi: $N"
  sleep 60
  echo "── akış işinin durumu (çöktü mü?) ──"
  docker compose exec -T spark pgrep -f "akis_is.py.*--etiket $E" >/dev/null && echo "akış işi HÂLÂ ÇALIŞIYOR" || echo "akış işi ÇÖKMÜŞ"
  grep -E "Exception|Error|WARN.*(Kafka|kafka|Connection)" kanit/akis-kirilma.log | sort | uniq -c | sort -rn | head -8
  echo "── üreticinin günlüğü (hata satırları) ──"
  grep -viE "gönderildi" kanit/kirilma-uretici.log | sort | uniq -c | sort -rn | head -8
  akis_durdur $E
  docker compose exec -T spark spark-submit is/akis_olc.py --konu $K --etiket $E --watermark-sn 150 --ad kirilma_kafka --gonderilen "${N:-0}" 2>&1 | grep "📏"
}

s3_deneyi() {
  echo "══ Kırılma 2 · toplu yazma sırasında S3 120 sn durur ══ ($(date +%H:%M:%S))"
  docker compose exec -T spark spark-submit is/a4_kesme_yaz.py --hedef delta --kur 2>&1 | grep -E "YAZMA"
  docker compose exec -T spark spark-submit is/a4_kesme_yaz.py --hedef delta > /tmp/s3k.log 2>&1 &
  P=$!
  sleep 25; echo "$(date +%H:%M:%S) docker compose stop s3"; docker compose stop s3
  sleep 120
  if kill -0 $P 2>/dev/null; then echo "$(date +%H:%M:%S) 120 sn sonra iş HÂLÂ ÇALIŞIYOR (asılı), hata satırı: $(grep -cE 'Exception|ERROR' /tmp/s3k.log)"
  else echo "$(date +%H:%M:%S) iş S3 kapalıyken SONLANDI"; fi
  echo "$(date +%H:%M:%S) docker compose start s3"; docker compose start s3
  T0=$(date +%s); wait $P; echo "$(date +%H:%M:%S) iş, S3 geldikten $(( $(date +%s) - T0 )) sn sonra bitti"
  grep -E "YAZMA|Exception|Caused" /tmp/s3k.log | cut -c1-220 | sort | uniq -c | sort -rn | head -6
  echo "── tablo okunabiliyor mu? (beklenen: üzerine yazma tamamlandıysa 12.000.000, değilse eski 3.000.000) ──"
  docker compose exec -T spark spark-submit is/a4_kesme_yaz.py --hedef delta --oku 2>&1 | grep OKUMA
}

tepe_deneyi() {
  echo "══ Kırılma 3 · tepe yük: akış işi sırayla 50, 2.000 ve 6.000 olay/s alır (tetik aralığı 10 sn) ══"
  local K=sensorler-tepe E=tepe
  konu_kur $K; cikti_temizle $E
  akis_baslat $K $E "2 minutes 30 seconds" kanit/akis-tepe.log
  for HIZ in 50 2000 6000; do
    T0=$(date +%s.%N)
    docker compose exec -T araclar python araclar/uretici.py --grup "$GRUP" --sablon iot --hiz $HIZ --sure 60 --konu $K 2>&1 | tail -n 1
    T1=$(date +%s.%N)
    echo "üretici: istenen $HIZ olay/s × 60 s; geçen süre $(awk "BEGIN{printf \"%.1f\", $T1-$T0}") s"
    sleep 20
    echo "── akış işinin son mikro-yığınları ($HIZ olay/s) ──"
    grep ILERLEME kanit/akis-tepe.log | grep A2_bolge | tail -n 4
  done
  akis_durdur $E
  echo "── Tek bölümün kapasitesi (Kafka'nın kendi araçlarıyla; 143 B'lık kayıt = ölçülen olay boyutu) ──"
  docker compose exec -T kafka $KB/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic perf-1 >/dev/null 2>&1 || true; sleep 3
  docker compose exec -T kafka $KB/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic perf-1 --partitions 1 >/dev/null
  echo "üretici (acks=all, 1 bölüm, 2.000.000 kayıt):"
  docker compose exec -T kafka $KB/kafka-producer-perf-test.sh --topic perf-1 --num-records 2000000 --record-size 143 \
      --throughput -1 --producer-props bootstrap.servers=localhost:9092 acks=all linger.ms=20 compression.type=lz4 2>&1 | tail -n 1
  echo "tüketici (1 bölüm):"
  docker compose exec -T kafka $KB/kafka-consumer-perf-test.sh --bootstrap-server localhost:9092 --topic perf-1 --messages 2000000 2>&1 | tail -n 2
}

case "${1:-hepsi}" in
  kafka) kafka_deneyi 2>&1 | tee kanit/kirilma-deneyi-kafka.txt ;;
  s3)    s3_deneyi    2>&1 | tee kanit/kirilma-deneyi-s3.txt ;;
  tepe)  tepe_deneyi  2>&1 | tee kanit/kirilma-deneyi-tepe.txt ;;
  hepsi) $0 kafka; $0 s3; $0 tepe ;;
esac
