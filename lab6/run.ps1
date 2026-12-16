$ErrorActionPreference = 'Stop'
Set-Location (Join-Path $PSScriptRoot '..')
$Python = (Resolve-Path '.\.venv\Scripts\python.exe').Path
$env:PYTHONUTF8 = '1'
$env:PYSPARK_PYTHON = $Python
$env:PYSPARK_DRIVER_PYTHON = $Python
$env:SPARK_LOCAL_IP = '127.0.0.1'
& $Python -m pytest lab6 -q --disable-warnings
if ($LASTEXITCODE -ne 0) { throw 'Tests failed' }
& $Python -u lab6\pipeline.py
if ($LASTEXITCODE -ne 0) { throw 'Pipeline failed' }
& $Python lab6\verify.py
if ($LASTEXITCODE -ne 0) { throw 'Verification failed' }
& $Python lab6\report.py
if ($LASTEXITCODE -ne 0) { throw 'Report generation failed' }
