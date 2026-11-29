# Carrega o banco OLTP AdventureWorks no container aw_postgres (banco "adventureworks").
# Usa o port para PostgreSQL mantido em https://github.com/lorint/AdventureWorks-for-Postgres
# Pré-requisitos: Docker Desktop rodando e `docker compose up -d` já executado.
$ErrorActionPreference = "Stop"

$raiz    = Split-Path -Parent $PSScriptRoot
$destino = Join-Path $raiz ".aw_source"
New-Item -ItemType Directory -Force $destino | Out-Null

# 1) Scripts de instalação do port para PostgreSQL
$zipPort = Join-Path $destino "aw-postgres.zip"
if (-not (Test-Path $zipPort)) {
    try {
        Invoke-WebRequest "https://github.com/lorint/AdventureWorks-for-Postgres/archive/refs/heads/master.zip" -OutFile $zipPort
    } catch {
        Invoke-WebRequest "https://github.com/lorint/AdventureWorks-for-Postgres/archive/refs/heads/main.zip" -OutFile $zipPort
    }
}
Expand-Archive $zipPort -DestinationPath $destino -Force
$pastaAw = Get-ChildItem $destino -Directory | Where-Object Name -like "AdventureWorks-for-Postgres*" | Select-Object -First 1

# 2) CSVs oficiais da Microsoft (OLTP install script)
$zipCsv = Join-Path $destino "AdventureWorks-oltp-install-script.zip"
if (-not (Test-Path $zipCsv)) {
    Invoke-WebRequest "https://github.com/Microsoft/sql-server-samples/releases/download/adventureworks/AdventureWorks-oltp-install-script.zip" -OutFile $zipCsv
}
Expand-Archive $zipCsv -DestinationPath $pastaAw.FullName -Force

# 3) Converte os CSVs (UTF-16 -> UTF-8, separadores) com o script Ruby do projeto, em um container
docker run --rm -v "$($pastaAw.FullName):/data" -w /data ruby:3.3-slim ruby update_csvs.rb
if ($LASTEXITCODE -ne 0) { throw "Falha ao converter os CSVs" }

# 4) Copia para o container e executa o install.sql no banco adventureworks
docker cp "$($pastaAw.FullName)" aw_postgres:/tmp/aw
docker exec -w /tmp/aw aw_postgres psql -U postgres -d adventureworks -v ON_ERROR_STOP=0 -q -f install.sql
if ($LASTEXITCODE -ne 0) { throw "Falha ao executar install.sql" }

docker exec aw_postgres psql -U postgres -d adventureworks -c "SELECT count(*) AS itens_pedido FROM sales.salesorderdetail;"
Write-Host "AdventureWorks OLTP carregado. Esperado: 121317 itens de pedido."
