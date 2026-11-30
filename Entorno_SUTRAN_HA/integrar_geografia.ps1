param(
    [switch]$Hdfs,
    [switch]$ModeloLocal
)

$ErrorActionPreference = 'Stop'
if ($Hdfs -and $ModeloLocal) {
    throw 'El modo HDFS del laboratorio excluye ModeloLocal.'
}

$repo = Split-Path -Parent $PSScriptRoot
$projectDir = Join-Path $repo 'Proyecto_SUTRAN'
$destination = Join-Path $projectDir 'documentation/geoespacial/entradas'
New-Item -ItemType Directory -Force -Path $destination | Out-Null
Copy-Item -LiteralPath (Join-Path $repo 'docs/evidencias/geoespacial/dim_geografia_departamento.csv') -Destination $destination
Copy-Item -LiteralPath (Join-Path $repo 'docs/evidencias/pipeline/indicadores_departamento_mes.csv') -Destination $destination

$mode = @()
if ($Hdfs) { $mode = @('--hdfs') }
if ($ModeloLocal) { $mode = @('--modelo-local') }
Push-Location -LiteralPath $PSScriptRoot
try {
    $compose = @('compose')
    if (-not (Test-Path -LiteralPath '.env')) { $compose += @('--env-file', '.env.example') }
    if (-not $Hdfs) {
        docker @compose run --rm --no-deps -T jupyter spark-submit --master 'local[2]' `
            --conf 'spark.driver.host=127.0.0.1' --conf 'spark.sql.warehouse.dir=file:///tmp/sutran-geografia-warehouse' `
            /project/scripts/integrar_geografia.py @mode
    } else {
        docker @compose exec -T jupyter spark-submit --master yarn /project/scripts/integrar_geografia.py @mode
    }
    if ($LASTEXITCODE) { throw "Spark terminó con código $LASTEXITCODE." }
} finally {
    Pop-Location
}
