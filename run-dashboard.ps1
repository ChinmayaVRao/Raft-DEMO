$ErrorActionPreference = 'Stop'
Set-Location -LiteralPath $PSScriptRoot
$installedJdk = Get-ChildItem -LiteralPath (Join-Path $env:ProgramFiles 'Java') -Directory -Filter 'jdk-*' -ErrorAction SilentlyContinue |
    Sort-Object LastWriteTime -Descending | Select-Object -First 1
$jdkBin = if ($env:JAVA_HOME) { Join-Path $env:JAVA_HOME 'bin' } elseif ($installedJdk) { Join-Path $installedJdk.FullName 'bin' } else { Split-Path (Get-Command javac).Source }
New-Item -ItemType Directory -Force -Path 'out' | Out-Null
& (Join-Path $jdkBin 'javac.exe') -encoding UTF-8 -d out src/RaftDashboard.java
if ($LASTEXITCODE -ne 0) { throw 'Dashboard compilation failed. Use JDK 17 or newer.' }
& (Join-Path $jdkBin 'java.exe') -cp out RaftDashboard $PSScriptRoot
