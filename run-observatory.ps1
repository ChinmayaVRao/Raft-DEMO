$ErrorActionPreference = 'Stop'
Set-Location -LiteralPath $PSScriptRoot

$installedJdk = Get-ChildItem -LiteralPath (Join-Path $env:ProgramFiles 'Java') -Directory -Filter 'jdk-*' -ErrorAction SilentlyContinue |
    Sort-Object LastWriteTime -Descending | Select-Object -First 1

$jdkBin = if ($env:JAVA_HOME) {
    Join-Path $env:JAVA_HOME 'bin'
} elseif ($installedJdk) {
    $installedJdk.FullName | Join-Path -ChildPath 'bin'
} else {
    Split-Path (Get-Command javac).Source
}

$env:PATH = "$jdkBin;$env:PATH"

$buildScript = Join-Path $PSScriptRoot 'build.ps1'
if (Test-Path -LiteralPath $buildScript) {
    & $buildScript
} else {
    New-Item -ItemType Directory -Force -Path 'out' | Out-Null
    $sources = Get-ChildItem -Path (Join-Path $PSScriptRoot 'src') -Recurse -Filter '*.java' | ForEach-Object { $_.FullName }
    & (Join-Path $jdkBin 'javac.exe') -encoding UTF-8 -d out $sources
    if ($LASTEXITCODE -ne 0) {
        throw "Compilation failed with exit code $LASTEXITCODE."
    }
}

Write-Host "Launching Raft Observatory UI (Review 3)..."
& (Join-Path $jdkBin 'java.exe') -cp out ui.RaftObservatory --root $PSScriptRoot @args
exit $LASTEXITCODE
