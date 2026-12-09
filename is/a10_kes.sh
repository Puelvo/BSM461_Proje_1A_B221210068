#!/bin/sh
# ADIM 10 · Z7 atomik yazma deneyi — yazmayı Ctrl+C ile yarıda keser, sonra tabloyu denetler.
#
#   docker compose exec spark sh is/a10_kes.sh delta            # Ctrl+C (SIGINT), yazma görevlerinden 4'ü bitince
#   docker compose exec spark sh is/a10_kes.sh parquet
#   docker compose exec spark sh is/a10_kes.sh delta KILL       # kill -9: elektrik kesilmesi gibi, temizlik şansı yok
#   3. argüman: g4 = 4 görev bitince kes (varsayılan) · 3 = yazma başladıktan 3 s sonra kes
# Tam yazma bu makinede 14–18 s sürüyor; süre oynadığı için sabit bekleme yerine görev sayısına göre kesilir.
#
# Terminalde Ctrl+C, ön plandaki SÜREÇ GRUBUNUN tamamına SIGINT gönderir (spark-submit'in Java'sı ve Python sürücüsü).
# Burada da aynısı yapılır: iş kendi süreç grubunda başlatılır ve sinyal gruba gönderilir. Betikteki arka plan işi
# SIGINT'i yok sayarak başlar (etkileşimsiz kabuk kuralı); küçük Python başlatıcı onu varsayılana döndürüp setsid ile
# yeni süreç grubu açar, sonra spark-submit'i exec eder. Elle yapmak isterseniz: komutu `--adim yaz` ile çalıştırıp
# YAZMA_BASLIYOR görünce birkaç saniye sonra Ctrl+C'ye basın.
B=${1:-delta}; SIG=${2:-INT}; BEKLE=${3:-g4}
case "$SIG" in INT) ETIKET=ctrl-c ;; KILL) ETIKET=kill-9 ;; *) ETIKET=$(echo "sig-$SIG" | tr 'A-Z' 'a-z') ;; esac
G=/tmp/a10-kes-$B.log

echo "1) önceki tam sürüm yazılıyor (surum=1) ..."
spark-submit is/a10_kes.py --bicim "$B" --adim hazirla 2>&1 | grep -E "^HAZIR|Error|Traceback"

echo "2) üzerine yazma (surum=2) başlıyor; kesme ölçütü $BEKLE (gN = N görev bitince, sayı = saniye) · SIG$SIG ..."
python3 -c "import os,signal,sys; signal.signal(signal.SIGINT, signal.SIG_DFL); os.setsid(); os.execvp(sys.argv[1], sys.argv[1:])" \
  spark-submit is/a10_kes.py --bicim "$B" --adim yaz > "$G" 2>&1 &
P=$!
until grep -q YAZMA_BASLIYOR "$G" 2>/dev/null; do
  kill -0 "$P" 2>/dev/null || { echo "iş başlamadan bitti:"; tail -20 "$G"; exit 1; }
  sleep 0.2
done
# Kesme anını bekle (yalnızca veri okuyan yazma aşaması sayılır; Delta'nın günlük okuma aşaması değil) ve o andaki durumu Spark UI'dan al: kaç görev bitti, kaç tanesi çalışıyor, ne kadar yazıldı
ASAMA=$(BEKLE="$BEKLE" G="$G" python3 - <<'EOF'
import json, os, time, urllib.request
bekle, gunluk = os.environ["BEKLE"], os.environ["G"]
k = "http://localhost:4040/api/v1/applications"
def asamalar():
    try:
        uyg = json.load(urllib.request.urlopen(k, timeout=3))[0]["id"]
        return json.load(urllib.request.urlopen(f"{k}/{uyg}/stages?status=active", timeout=3))
    except Exception:
        return []
bitti = lambda: "YAZMA_BITTI" in open(gunluk, encoding="utf-8", errors="ignore").read()
son = time.time() + 120
if bekle.startswith("g"):
    hedef = int(bekle[1:])
    while time.time() < son and not bitti() and not any(s["numCompleteTasks"] >= hedef and s["inputBytes"] > 0 for s in asamalar()):
        time.sleep(0.25)
else:
    time.sleep(float(bekle))
st = asamalar()
print("; ".join(f"aşama {s['stageId']}: {s['numCompleteTasks']}/{s['numTasks']} görev bitti, {s['numActiveTasks']} çalışıyor, "
                f"okunan {s['inputBytes'] / 2**20:.0f} MiB, yazılan {s['outputBytes'] / 2**20:.1f} MiB" for s in st) or "etkin aşama yok")
EOF
)
if grep -q YAZMA_BITTI "$G"; then KESME="GEÇ: yazma kesilmeden bitti"; else KESME="yazma sürerken SIG$SIG · son Spark UI görüntüsü (yük altında birkaç saniye gecikebilir): $ASAMA"; fi
ZAMAN=$(date -u +%H:%M:%S.%3N)
kill -s "$SIG" -- "-$P"
wait "$P"; KOD=$?
echo "   yazma işinin çıkış kodu: $KOD · $KESME"
grep -m3 -E "YAZMA_BITTI|KeyboardInterrupt|cancelled|SparkContext was shut down|Job aborted" "$G" | cut -c1-160

echo "3) tablo denetleniyor ..."
spark-submit is/a10_kes.py --bicim "$B" --adim denetle --etiket "$ETIKET" --not "sinyal $ZAMAN UTC · $KESME · çıkış kodu $KOD" 2>&1 \
  | grep -v -E "WARN|INFO|^Scaling|^Picked up|^:: |^\s+confs|^\s+found|^\s*-+$|resolving|artifacts copied|^\s+\|"
