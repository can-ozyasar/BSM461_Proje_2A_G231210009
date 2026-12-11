#!/usr/bin/env bash
# BSM461 Dönem Projesi · Şablon 3 (IoT) · bütün hattı sıfırdan çalıştırır ve kanit/ klasörünü doldurur.
#
#   ./calistir.sh hazirlik   # kapsayıcılar + MongoDB + senaryo kartı + ortam doğrulama        (~5–15 dk ilk sefer)
#   ./calistir.sh toplu      # veri üretimi + Adım 3–10 (Z1 Z2 Z3 Z4 Z5 Z7 Z10) + servis (Z6) + pano (Z9)   (~10 dk)
#   ./calistir.sh akis       # Adım 11 (Z8): watermark + yeniden başlatma + uyarı gecikmesi deneyleri   (~45 dk)
#   ./calistir.sh kirilma    # Adım 14 (Z11): Kafka düşer, S3 düşer, tepe yük                          (~10 dk)
#   ./calistir.sh rapor      # kanit/olcumler.csv → rapor/rapor.md, rapor.docx, sunum.md, sunum.pptx
#   ./calistir.sh hepsi      # hepsi sırayla
#
# Windows: Git Bash ya da WSL içinde çalıştırın (README → "Windows").
set -euo pipefail
cd "$(dirname "$0")"
export GRUP=${GRUP:-G231210009}
SABLON=iot
adim() { echo; echo "━━━━━━━━ $* ━━━━━━━━ ($(date +%H:%M:%S))"; }
spark() { docker compose exec -T spark spark-submit "$@" 2>&1 | grep -vE "^\s*$|WARN|Picked up JAVA_TOOL"; }
py() { docker compose exec -T araclar python "$@"; }

hazirlik() {
  adim "Kapsayıcılar (çekirdek + MongoDB)"
  docker compose build araclar   # araç imajı yerelde kurulur (Docker Hub’da yok)
  docker compose up -d
  docker compose --profile servis up -d
  adim "Spark kapsayıcısına pymongo (servis deposuna yazmak için; kapsayıcı yeniden kurulunca tekrar gerekir)"
  docker compose exec -T spark pip install -q pymongo==4.10.1 2>&1 | grep -v "root" || true
  mkdir -p kanit
  adim "Senaryo kartı → kanit/senaryo.txt"
  py araclar/senaryo.py --grup "$GRUP" --sablon $SABLON | tee kanit/senaryo.txt
  adim "Ortam doğrulama → kanit/ortam.txt  (ekran görüntüsünü kanit/ortam.png olarak siz alın)"
  ./dogrula.sh --tam | tee kanit/ortam.txt || true
}

toplu() {
  adim "Adım 6.1 · 14 günlük 3 milyon olay → s3://ham/iot/"
  py araclar/uretici.py --grup "$GRUP" --sablon $SABLON --toplu 3000000 --gun 14 | tail -n 3
  adim "Adım 3–4 · veriyi tanı, kusurlar, ölçek (Z1, Z10)";           spark is/a1_tani.py
  adim "Adım 6 · JSON↔Parquet, kodekler, S3 düzeni (Z2, Z4)";          spark is/a2_bicim.py
  adim "Adım 7 · bölüm anahtarı, sıcak nokta, tuzlama (Z3)";           spark is/a3_sicak.py
  adim "Adım 8 · toplu iş + explain + join performansı (Z5, Z10)";     spark is/toplu_is.py --olcum
  adim "Adım 10 · Delta: ikinci yazma, geçmiş, zaman yolculuğu (Z7)";  spark is/a4_delta.py
  adim "Adım 10.4 · yarıda kesme deneyi: Delta ↔ çıplak Parquet (Z7)"; ./deneyler/kesme_deneyi.sh
  adim "Adım 9 · servis deposu: MongoDB yükleme + ölçüm (Z6)";         spark is/a5_servis.py; py analiz/servis_olc.py
  adim "Adım 8.6 · iki grafik (Z10)";                                   py analiz/grafikler.py
  adim "Adım 12 · pano (Z9)";                                           py analiz/pano.py --bir-kez
  adim "Şekil 0 · mimari şema";                                         py analiz/mimari.py
}

akis() {
  adim "Adım 11.4 · watermark deneyi (Z8)";        ./deneyler/watermark_deneyi.sh
  adim "Adım 11.5 · yeniden başlatma deneyi (Z8)"; ./deneyler/yeniden_baslatma.sh
  adim "Adım 11 · A1 uyarı gecikmesi (Z8)";        ./deneyler/uyari_deneyi.sh
  adim "Servis ölçümü (uyarılar geldikten sonra) ve pano"; py analiz/servis_olc.py; py analiz/pano.py --bir-kez
}

kirilma() { adim "Adım 14 · kırılma deneyleri (Z11)"; ./deneyler/kirilma_deneyi.sh hepsi; py analiz/tepe_olc.py; }

rapor() {
  adim "Şekil 0 · mimari şema (güncel bölüm sayısıyla)"
  py analiz/mimari.py
  adim "Rapor: kanit/olcumler.csv → rapor/"
  py analiz/rapor_uret.py
  if command -v pandoc >/dev/null; then
    (cd rapor && pandoc rapor.md -o rapor.docx --resource-path=.:../kanit && echo "✓ rapor/rapor.docx")
    (cd rapor && pandoc sunum.md -o sunum.pptx --resource-path=.:../kanit && echo "✓ rapor/sunum.pptx")
  else
    echo "ℹ️  pandoc yok: rapor/rapor.md dosyasını Word/Google Docs'a yapıştırın ya da pandoc kurun."
  fi
}

case "${1:-hepsi}" in
  hazirlik) hazirlik ;;
  toplu)    toplu ;;
  akis)     akis ;;
  kirilma)  kirilma ;;
  rapor)    rapor ;;
  hepsi)    rm -f kanit/olcumler.csv; hazirlik; toplu; akis; kirilma; rapor ;;
  *) echo "kullanım: ./calistir.sh [hazirlik|toplu|akis|kirilma|rapor|hepsi]"; exit 1 ;;
esac
echo; echo "✓ bitti ($(date +%H:%M:%S)) — ölçümler: kanit/olcumler.csv"
