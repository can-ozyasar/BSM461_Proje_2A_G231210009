#!/usr/bin/env bash
# ADIM 11 · A1 uyarı gecikmesi (Z8): kartın sınırı "uyarı ≤ 120 s".
# Arızalı bir sensörün (sensor-101, TX-200 grubu) son 200 sn'sini taklit eden 40 ölçüm (yarısı titreşim 2,5 g)
# Kafka'ya basılır; uyarının MongoDB'ye yazıldığı an ile olayın Kafka'ya ulaştığı an karşılaştırılır.
#   ./deneyler/uyari_deneyi.sh
# Not: üreticinin gerçek arızaları günde bir saatte yoğunlaşır (toplu veride Şekil 2); canlı akışta o saati beklememek için
#      deneyde olaylar elle basılıyor. Akış işi ve ölçüm aynıdır.
source "$(dirname "$0")/ortak.sh"
K=sensorler-uyari; E=uyari
{
konu_kur $K; cikti_temizle $E
docker compose exec -T mongo mongosh --quiet --eval 'db.getSiblingDB("iot").uyari.deleteMany({_id: /^sensor-101\|/})' >/dev/null
akis_baslat $K $E "2 minutes 30 seconds" kanit/akis-uyari.log --mongo
docker compose exec -T araclar python -c "
import json, datetime as d
n = d.datetime.now(d.timezone.utc)
for i in range(40):
    t = (n - d.timedelta(seconds=i * 5)).isoformat(timespec='milliseconds').replace('+00:00', 'Z')
    print(json.dumps({'olay_zamani': t, 'sensor_id': 'sensor-101', 'bolge': 'Ege', 'sicaklik': 58.0,
                      'nem': 40.0, 'titresim': 2.5 if i % 2 else 0.2}))" > /tmp/uyari.jsonl
echo "$(date +%H:%M:%S) 40 olay Kafka'ya basılıyor"
docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic $K < /tmp/uyari.jsonl
sleep 40
docker compose exec -T araclar python analiz/uyari_olc.py
akis_durdur $E
} 2>&1 | grep -v JAVA_TOOL | tee kanit/uyari-deneyi.txt
