# ADIM 14 · Z11 kırılma deneyi 2 — toplu iş S3'e yazarken S3'ü durdur (docker compose stop s3).
#
#   powershell -ExecutionPolicy Bypass -File is\z11_s3_durdur.ps1 -Bicim delta   -Kesinti 60
#   powershell -ExecutionPolicy Bypass -File is\z11_s3_durdur.ps1 -Bicim parquet -Kesinti 60
#
# Ana makinede (Windows, PowerShell) çalışır: S3'ü durdurmak kapsayıcının dışından yapılabilir.
# Akış: (1) 3 milyon ham olay surum=1 olarak yazılır (is/a10_kes.py --adim hazirla)
#       (2) aynı veri surum=2 olarak üzerine yazılmaya başlar; yazma aşamasında -Gorev kadar görev bitince S3 durdurulur
#       (3) -Kesinti saniye boyunca her 10 s'de Spark'ın durumu kaydedilir, sonra S3 yeniden başlatılır
#       (4) yazma işinin bitmesi beklenir (en çok -Sinir s), tablo denetlenir (is/a10_kes.py --adim denetle)
# Çıktı: kanit/kirilma-deneyi-s3-<biçim>-<kesinti sn>.txt (zaman çizelgesi + işin hata satırları + denetim)
param(
    [ValidateSet("delta", "parquet")][string]$Bicim = "delta",
    [string]$Etiket = "",
    [int]$Kesinti = 60,
    [int]$Gorev = 2,
    [int]$Sinir = 600
)
$ErrorActionPreference = "Continue"
$KOK = Split-Path -Parent $PSScriptRoot
Set-Location $KOK
$UI = "http://localhost:4040/api/v1/applications"
$cizelge = New-Object System.Collections.Generic.List[string]
$t0 = Get-Date
function Yaz([string]$m) {
    $s = "{0:HH:mm:ss} UTC  +{1,5:0.0} s  {2}" -f (Get-Date).ToUniversalTime(), ((Get-Date) - $t0).TotalSeconds, $m
    $cizelge.Add($s); Write-Host $s
}
function Asama {
    try {
        $id = (Invoke-RestMethod "$UI" -TimeoutSec 3)[0].id
        $st = @(Invoke-RestMethod "$UI/$id/stages?status=active" -TimeoutSec 3)
        if ($st.Count -eq 0) { return "etkin aşama yok" }
        ($st | ForEach-Object { "aşama $($_.stageId): $($_.numCompleteTasks)/$($_.numTasks) bitti, $($_.numActiveTasks) çalışıyor, $($_.numFailedTasks) başarısız, yazılan {0:0.0} MiB" -f ($_.outputBytes / 1MB) }) -join "; "
    } catch { "Spark UI yanıt vermiyor" }
}

Yaz "(1) önceki tam sürüm yazılıyor (surum=1), biçim $Bicim"
docker compose exec -T spark spark-submit is/a10_kes.py --bicim $Bicim --adim hazirla 2>&1 | Where-Object { $_ -match "^HAZIR" } | ForEach-Object { Yaz $_ }

$gunluk = Join-Path $env:TEMP "z11-s3-$Bicim-is.log"; $hata = "$gunluk.err"
Remove-Item $gunluk, $hata -ErrorAction SilentlyContinue
$is = Start-Process docker -ArgumentList "compose exec -T spark spark-submit is/a10_kes.py --bicim $Bicim --adim yaz" `
        -RedirectStandardOutput $gunluk -RedirectStandardError $hata -PassThru -NoNewWindow
$null = $is.Handle   # Start-Process + yönlendirme ile ExitCode ancak tutamaç erkenden alınırsa dolar
Yaz "(2) üzerine yazma başladı (surum=2)"
$son = (Get-Date).AddSeconds(120)
while ((Get-Date) -lt $son -and -not $is.HasExited) {
    try {
        $id = (Invoke-RestMethod "$UI" -TimeoutSec 3)[0].id
        $st = @(Invoke-RestMethod "$UI/$id/stages?status=active" -TimeoutSec 3)
        if ($st | Where-Object { $_.inputBytes -gt 0 -and $_.numCompleteTasks -ge $Gorev }) { break }
    } catch {}
    Start-Sleep -Milliseconds 250
}
if ($is.HasExited) { Yaz "UYARI: yazma S3 durdurulmadan bitti — deney geçersiz"; }
Yaz "S3 durdurulmadan hemen önce: $(Asama)"
docker compose stop s3 2>&1 | Out-Null
Yaz "(3) docker compose stop s3 — S3 durdu"

$bitis = (Get-Date).AddSeconds($Kesinti)
while ((Get-Date) -lt $bitis) {
    Start-Sleep -Seconds 10
    Yaz ("  kesinti sürüyor · iş " + $(if ($is.HasExited) { "BİTTİ" } else { "çalışıyor" }) + " · " + (Asama))
}
docker compose start s3 2>&1 | Out-Null
do { Start-Sleep -Seconds 2; $s = docker inspect -f "{{.State.Health.Status}}" bsm461-s3 } while ($s -ne "healthy" -and ((Get-Date) - $bitis).TotalSeconds -lt 120)
Yaz "(4) docker compose start s3 — S3 yeniden ayakta ($s)"

$son = (Get-Date).AddSeconds($Sinir)
$sonDurum = (Get-Date)
while (-not $is.HasExited -and (Get-Date) -lt $son) {
    Start-Sleep -Seconds 2
    if (((Get-Date) - $sonDurum).TotalSeconds -ge 20) { Yaz "  iş hâlâ çalışıyor · $(Asama)"; $sonDurum = Get-Date }
}
if (-not $is.HasExited) {
    Yaz "İş $Sinir s içinde bitmedi — öldürülüyor"
    docker compose exec -T spark sh -c "pkill -9 -f '[a]10_kes.py'" 2>&1 | Out-Null
    $is.WaitForExit(30000) | Out-Null
}
$is.WaitForExit(); $kod = $is.ExitCode
$cikti = @(Get-Content $gunluk -ErrorAction SilentlyContinue) + @(Get-Content $hata -ErrorAction SilentlyContinue)
$bitti = $cikti | Where-Object { $_ -match "YAZMA_BITTI" }
Yaz ("(5) yazma işi bitti · çıkış kodu $kod · " + $(if ($bitti) { "YAZMA_BITTI görüldü: $bitti" } else { "YAZMA_BITTI yok (iş hata ile bitti)" }))

# İşin hata satırları: istisna adları ve ilk mesajları (yığın izleri değil)
$hatalar = $cikti | Where-Object { $_ -match "Exception|Error|refused|Unable to|UnknownHost|timed out|abort" -and $_ -notmatch "^\s+at |WARN NativeCodeLoader" } |
           ForEach-Object { if ($_.Length -gt 220) { $_.Substring(0, 220) } else { $_ } } | Select-Object -Unique -First 12

Yaz "(6) tablo denetleniyor"
$not = "S3 $Kesinti s durduruldu (yazma aşamasında $Gorev görev bitince) · yazma işinin çıkış kodu $kod"
$denetim = docker compose exec -T spark spark-submit is/a10_kes.py --bicim $Bicim --adim denetle --etiket $(if ($Etiket) { $Etiket } else { "s3-durdur-$Kesinti" }) --not "$not" 2>&1 |
           Where-Object { $_ -notmatch "WARN|INFO|^Scaling|^Picked up|^:: |resolving|found |confs|artifacts|^\s+\||^\s*-+$" }

$metin = @("# Z11 kırılma deneyi 2 — toplu iş S3'e yazarken docker compose stop s3 · biçim: $Bicim",
           "# is/z11_s3_durdur.ps1 -Bicim $Bicim -Kesinti $Kesinti -Gorev $Gorev · ana makine (kanit/ortam.txt)", "",
           "## Zaman çizelgesi") + $cizelge + @("", "## Yazma işinin hata satırları (ilk 12, tekilleştirilmiş)") +
         $(if ($hatalar) { $hatalar } else { "(yok)" }) + @("", "## Denetim (is/a10_kes.py --adim denetle)") + $denetim
$yol = Join-Path $KOK "kanit\kirilma-deneyi-s3-$Bicim-$Kesinti.txt"
[IO.File]::WriteAllLines($yol, $metin, (New-Object Text.UTF8Encoding $false))
Write-Host "→ $yol"
