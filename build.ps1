$ErrorActionPreference = "Stop"

$root = $PSScriptRoot
$srcDir = Join-Path $root "src"
$testsDir = Join-Path $root "tests"
$outDir = Join-Path $root "out"

if (-not (Test-Path $outDir)) {
    New-Item -ItemType Directory -Path $outDir | Out-Null
}

$javaFiles = @()
if (Test-Path $srcDir) {
    $javaFiles += Get-ChildItem -Path $srcDir -Recurse -Filter "*.java" | ForEach-Object { $_.FullName }
}
if (Test-Path $testsDir) {
    $javaFiles += Get-ChildItem -Path $testsDir -Recurse -Filter "*.java" | ForEach-Object { $_.FullName }
}

if ($javaFiles.Count -eq 0) {
    Write-Error "No Java source files found under $srcDir or $testsDir"
    exit 1
}

$argFile = Join-Path $outDir "sources.list"
$quotedFiles = $javaFiles | ForEach-Object { '"' + ($_ -replace '\\', '/') + '"' }
[System.IO.File]::WriteAllLines($argFile, $quotedFiles, (New-Object System.Text.UTF8Encoding($false)))

Write-Host "Compiling $($javaFiles.Count) Java source files into $outDir..."
& javac -encoding UTF-8 -d $outDir "@$argFile"
if ($LASTEXITCODE -ne 0) {
    Write-Error "javac compilation failed with exit code $LASTEXITCODE"
    exit $LASTEXITCODE
}

Remove-Item -Path $argFile -Force -ErrorAction SilentlyContinue
Write-Host "Build succeeded ($($javaFiles.Count) files compiled to $outDir)."
