#!/usr/bin/env bash
# ADIM 11.4 · Watermark deneyi (Z8): aynı süre, iki (+1) geç veri koşulu.
#   ./deneyler/watermark_deneyi.sh [saniye]      (varsayılan 360 s üretim; toplam ~30 dk)
#   1) kart oranı (%15, ≤ 2 dk) + watermark 2 dk 30 sn   (seçtiğimiz ayar)
#   2) --gec-orani 0.3            + watermark 2 dk 30 sn   (yönergedeki deney)
#   3) --gec-orani 0.3            + watermark 30 sn         (kısa watermark'ın bedeli — karşılaştırma)
source "$(dirname "$0")/ortak.sh"
SN=${1:-360}
calistir() {   # calistir <ad> <watermark> <wm_sn> <gec_orani|kart>
  local ad=$1 wm=$2 wmsn=$3 gec=$4 konu="sensorler-$1"
  echo "══ $ad · watermark $wm · geç oranı $gec ══"
  konu_kur "$konu"; cikti_temizle "$ad"
  akis_baslat "$konu" "$ad" "$wm" "kanit/akis-$ad.log"
  if [ "$gec" = kart ]; then N=$(uretici "$konu" "$SN"); else N=$(uretici "$konu" "$SN" --gec-orani "$gec"); fi
  echo "üretici gönderdi: $N"
  sleep 60; akis_durdur "$ad"
  docker compose exec -T spark spark-submit is/akis_olc.py --konu "$konu" --etiket "$ad" --watermark-sn "$wmsn" --ad "wm_$ad" --gonderilen "${N:-0}" 2>&1 | grep "📏"
}
calistir kart   "2 minutes 30 seconds" 150 kart  | tee    kanit/watermark-deneyi.txt
calistir gec30  "2 minutes 30 seconds" 150 0.3   | tee -a kanit/watermark-deneyi.txt
calistir kisa30 "30 seconds"            30 0.3   | tee -a kanit/watermark-deneyi.txt
