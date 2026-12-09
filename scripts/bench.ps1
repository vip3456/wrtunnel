# bench.ps1 - wrtunnel 吞吐基准：P2P / relay 两种模式下的上传与下载测速
# 用法: powershell -ExecutionPolicy Bypass -File scripts\bench.ps1 [-Binary <exe>] [-SizeMB 64] [-Mode p2p|relay|both]
# 原理: 本机起一个流式 HTTP 端点（HttpListener），经 wrtunnel 隧道转发后用 curl 计速，
#       避免引入外部依赖；speed_download/speed_upload 由 curl 直接给出。
param(
    [string]$Binary = "",
    [int]$SizeMB = 64,
    [ValidateSet("p2p", "relay", "both")]
    [string]$Mode = "both"
)
$ErrorActionPreference = "Continue"
if ($Binary -eq "") {
    $local = Join-Path $PSScriptRoot "..\dist\wrtunnel-windows-amd64.exe"
    if (Test-Path $local) { $Binary = $local } else { $Binary = Join-Path $PSScriptRoot "..\wrtunnel.exe" }
}
$Binary = Resolve-Path $Binary
Write-Host "wrtunnel 吞吐基准  binary=$Binary  size=${SizeMB}MB  mode=$Mode"

# ---- 端口规划（避开常用端口）----
$srvPort = 18898; $conPort = 18899; $benchPort = 18099; $fwdPort = 19099

# ---- 进程管理 ----
$script:procs = @()
$script:listener = $null
function Cleanup {
    foreach ($p in $script:procs) { try { Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue } catch {} }
    if ($script:listener) { try { $script:listener.Stop() } catch {} }
}

# ---- 本机基准 HTTP 服务（隧道对端的"内网服务"，跑在后台 Job 里）----
$script:listenerMarker = Join-Path $env:TEMP "wrt-bench-listener.err"
Remove-Item $script:listenerMarker -Force -ErrorAction SilentlyContinue
$job = Start-Job -ScriptBlock {
    param($port, $marker)
    $l = [System.Net.HttpListener]::new()
    $l.Prefixes.Add("http://127.0.0.1:${port}/")
    try { $l.Start(); "LISTENER OK" | Set-Content $marker }
    catch { "LISTENER FAIL: $_" | Set-Content $marker; return }
    $buf = New-Object byte[] (1MB)
    $rng = New-Object System.Random 42
    $rng.NextBytes($buf)
    while ($l.IsListening) {
        $ctx = $l.GetContext()
        try {
            if ($ctx.Request.Url.PathAndQuery -like "/download*") {
                $n = 0L; [long]::TryParse($ctx.Request.QueryString["bytes"], [ref]$n) | Out-Null
                if ($n -le 0) { $n = 64MB }
                $ctx.Response.ContentType = "application/octet-stream"
                $ctx.Response.SendChunked = $true
                $left = $n
                while ($left -gt 0) {
                    $w = [Math]::Min($buf.Length, $left)
                    $ctx.Response.OutputStream.Write($buf, 0, $w)
                    $left -= $w
                }
                $ctx.Response.OutputStream.Close()
            } elseif ($ctx.Request.Url.PathAndQuery -like "/upload*") {
                $ms = New-Object System.IO.MemoryStream
                $ctx.Request.InputStream.CopyTo($ms)
                $body = [System.Text.Encoding]::UTF8.GetBytes("ok bytes=" + $ms.Length)
                $ctx.Response.ContentType = "text/plain"
                $ctx.Response.ContentLength64 = $body.Length
                $ctx.Response.OutputStream.Write($body, 0, $body.Length)
                $ctx.Response.OutputStream.Close()
                $ms.Dispose()
            } else {
                $ctx.Response.StatusCode = 404
                $ctx.Response.Close()
            }
        } catch { try { $ctx.Response.Abort() } catch {} }
    }
} -ArgumentList $benchPort, $script:listenerMarker
Start-Sleep 1
"listener marker: $(Get-Content $script:listenerMarker -ErrorAction SilentlyContinue)  job=$($job.State)"

function Start-Tunnel([string]$community, [bool]$relay) {
    $logDir = Join-Path $env:TEMP "wrt-bench-logs"
    New-Item -ItemType Directory -Force -Path $logDir | Out-Null
    $tag = "$community-$PID"
    $srv = Start-Process $Binary -ArgumentList @("server","--listen","127.0.0.1:$srvPort","--console-listen","127.0.0.1:$conPort","--token","tk") -PassThru -RedirectStandardError "$logDir\$tag-srv.err" -RedirectStandardOutput "$logDir\$tag-srv.out"
    $expArgs = @("client","--server","ws://127.0.0.1:$srvPort/ws","--community",$community,"--password","bench","--expose","127.0.0.1:$benchPort")
    if ($relay) { $expArgs += "--force-relay" }
    $exp = Start-Process $Binary -ArgumentList $expArgs -PassThru -RedirectStandardError "$logDir\$tag-exp.err" -RedirectStandardOutput "$logDir\$tag-exp.out"
    Start-Sleep 3
    $fwdArgs = @("tcp","--server","ws://127.0.0.1:$srvPort/ws","--community",$community,"--password","bench","--forward","127.0.0.1:${fwdPort}:auto:$benchPort")
    if ($relay) { $fwdArgs += "--force-relay" }
    $fwd = Start-Process $Binary -ArgumentList $fwdArgs -PassThru -RedirectStandardError "$logDir\$tag-fwd.err" -RedirectStandardOutput "$logDir\$tag-fwd.out"
    Start-Sleep 8
    $script:procs = @($srv, $exp, $fwd)
    $script:logTag = $tag
}

function Measure-Throughput {
    # 探活：小请求确认隧道连通，失败则输出诊断
    $probe = & curl.exe -s --noproxy "*" -o NUL --max-time 20 -w "%{http_code}" "http://127.0.0.1:${fwdPort}/download?bytes=1000" 2>&1
    if ("$probe" -ne "200") {
        Write-Host "  探活失败 (http_code=$probe)  listener=$(Get-Content $script:listenerMarker -ErrorAction SilentlyContinue)  job=$($job.State)" -ForegroundColor Yellow
        foreach ($p in $script:procs) {
            if ($p.HasExited) { Write-Host "  进程已退出: pid=$($p.Id)" -ForegroundColor Yellow }
        }
        $logDir = Join-Path $env:TEMP "wrt-bench-logs"
        foreach ($f in Get-ChildItem "$logDir\*$script:logTag-*.err" -ErrorAction SilentlyContinue) {
            Write-Host "  --- $($f.Name) ---" -ForegroundColor Yellow
            Get-Content $f.FullName | Select-Object -Last 8 | ForEach-Object { Write-Host "  $_" -ForegroundColor Yellow }
        }
        return [pscustomobject]@{ DownloadMBps = 0; DownloadSec = 0; UploadMBps = 0; UploadSec = 0 }
    }
    # 下载
    $dl = & curl.exe -sS --noproxy "*" -o NUL --max-time 600 -w "%{speed_download} %{time_total}" "http://127.0.0.1:${fwdPort}/download?bytes=$($SizeMB)MB" 2>&1
    Write-Host "  dl raw: [$dl]"
    $dlParts = ("$dl" -split ' ')
    $dlSpeed = [double]$dlParts[0] / 1MB
    $dlTime = [double]$dlParts[1]
    # 上传（生成临时文件）
    $upFile = Join-Path $env:TEMP ("wrt-bench-" + [guid]::NewGuid().ToString("N") + ".bin")
    $fs = [System.IO.File]::Create($upFile)
    $buf = New-Object byte[] (1MB)
    for ($i = 0; $i -lt $SizeMB; $i++) { $fs.Write($buf, 0, $buf.Length) }
    $fs.Close()
    $ul = & curl.exe -sS --noproxy "*" -o NUL --max-time 600 -w "%{speed_upload} %{time_total}" --data-binary "@$upFile" "http://127.0.0.1:${fwdPort}/upload" 2>&1
    Write-Host "  ul raw: [$ul]"
    Remove-Item $upFile -Force -ErrorAction SilentlyContinue
    $ulParts = ("$ul" -split ' ')
    $ulSpeed = [double]$ulParts[0] / 1MB
    $ulTime = [double]$ulParts[1]
    [pscustomobject]@{
        DownloadMBps = [Math]::Round($dlSpeed, 2)
        DownloadSec  = [Math]::Round($dlTime, 2)
        UploadMBps   = [Math]::Round($ulSpeed, 2)
        UploadSec    = [Math]::Round($ulTime, 2)
    }
}

$results = @()
if ($Mode -in @("p2p", "both")) {
    Write-Host "`n[P2P] 建立隧道..."
    Start-Tunnel ("bench-p2p-" + (Get-Date -Format "HHmmss")) $false
    $r = Measure-Throughput
    $results += [pscustomobject]@{ Mode = "p2p"; DownloadMBps = $r.DownloadMBps; DownloadSec = $r.DownloadSec; UploadMBps = $r.UploadMBps; UploadSec = $r.UploadSec }
    Cleanup; $script:procs = @(); Start-Sleep 1
}
if ($Mode -in @("relay", "both")) {
    Write-Host "`n[Relay] 建立隧道..."
    Start-Tunnel ("bench-relay-" + (Get-Date -Format "HHmmss")) $true
    $r = Measure-Throughput
    $results += [pscustomobject]@{ Mode = "relay"; DownloadMBps = $r.DownloadMBps; DownloadSec = $r.DownloadSec; UploadMBps = $r.UploadMBps; UploadSec = $r.UploadSec }
    Cleanup; $script:procs = @()
}

Stop-Job $job -ErrorAction SilentlyContinue; Remove-Job $job -Force -ErrorAction SilentlyContinue
Write-Host "`n==== 吞吐结果（每方向 ${SizeMB}MB）===="
$results | Format-Table Mode, DownloadMBps, DownloadSec, UploadMBps, UploadSec -AutoSize | Out-String -Width 120 | Write-Host
Write-Host "说明: 数值为本机回环经隧道转发的吞吐（MB/s），P2P 走 DTLS 直连，Relay 经服务端中转；"
Write-Host "      实际跨网吞吐取决于两端带宽与 RTT，本基准用于回归对比而非绝对性能。"
