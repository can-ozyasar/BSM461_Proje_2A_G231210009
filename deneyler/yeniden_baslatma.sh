#!/usr/bin/env bash
# ADIM 11.5 · Yeniden başlatma deneyi (Z8): akış işini yarıda öldür, yeniden başlat.
#   ./deneyler/yeniden_baslatma.sh
# Beklenen (tam bir kez): sayıma girmeyen 0, çift yazılan pencere 0.
source "$(dirname "$0")/ortak.sh"
K=sensorler-yb; E=yb
{
echo "══ yeniden başlatma deneyi ══"
konu_kur $K; cikti_temizle $E
akis_baslat $K $E "2 minutes 30 seconds" kanit/akis-yb-1.log --mongo
uretici $K 300 > /tmp/yb_n.txt &
UP=$!
sleep 90
akis_durdur $E                      # çökme: süreç kill -9
echo "$(date +%H:%M:%S) iş 45 sn kapalı kalıyor; üretici yazmaya devam ediyor"
sleep 45
akis_baslat $K $E "2 minutes 30 seconds" kanit/akis-yb-2.log --mongo   # aynı checkpoint'ten devam
wait $UP; N=$(cat /tmp/yb_n.txt); echo "üretici gönderdi: $N"
sleep 60; akis_durdur $E
docker compose exec -T spark spark-submit is/akis_olc.py --konu $K --etiket $E --watermark-sn 150 --ad yeniden_baslatma --gonderilen "${N:-0}" 2>&1 | grep "📏"
echo "A2 tablosunun commit geçmişi (her mikro-yığın tek commit; zaman damgalarındaki boşluk = işin kapalı kaldığı süre):"
docker compose exec -T spark spark-submit is/delta_gecmis.py s3a://tablolar/akis_${E}_a2 2>&1 | grep -E "^\|" | head -30
} | tee kanit/yeniden-baslatma-deneyi.txt
