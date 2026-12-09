# build-all.ps1 - cross-compile wrtunnel for all supported platforms.
# Usage: powershell -ExecutionPolicy Bypass -File build-all.ps1 [-Version v1.0.0]
param([string]$Version = "dev")
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot
$env:CGO_ENABLED = "0"
$dist = Join-Path $PSScriptRoot "dist"
New-Item -ItemType Directory -Force -Path $dist | Out-Null
$targets = @(
  @("windows","amd64"), @("windows","386"), @("windows","arm64"),
  @("linux","amd64"), @("linux","386"), @("linux","arm"), @("linux","arm64"), @("linux","riscv64"),
  @("darwin","amd64"), @("darwin","arm64"), @("freebsd","amd64")
)
foreach ($t in $targets) {
  $env:GOOS = $t[0]; $env:GOARCH = $t[1]
  $name = "wrtunnel-$($t[0])-$($t[1])"
  if ($t[0] -eq "windows") { $name = $name + ".exe" }
  go build -trimpath -ldflags "-s -w -X main.Version=$Version" -o (Join-Path $dist $name) .
  if ($LASTEXITCODE -ne 0) { throw "build failed: $name" }
  Write-Output "OK  $name"
}
# checksums
$lines = Get-ChildItem $dist -File | Where-Object { $_.Name -ne "SHA256SUMS.txt" } | Sort-Object Name | ForEach-Object {
  $h = (Get-FileHash $_.FullName -Algorithm SHA256).Hash.ToLower()
  "$h  $($_.Name)"
}
Set-Content -Path (Join-Path $dist "SHA256SUMS.txt") -Value $lines -Encoding ASCII
Write-Output "done. checksums written to dist/SHA256SUMS.txt"
