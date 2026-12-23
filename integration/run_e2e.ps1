
$ErrorActionPreference = "Stop"

$ProjectDir = Split-Path -Parent $PSScriptRoot
Set-Location $ProjectDir

Write-Host "=============================================="
Write-Host " TELECOM-BDA - SPRINT 4 - TEST E2E"
Write-Host "=============================================="

# Vérifier Docker
if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    throw "Docker est introuvable."
}

docker compose version
if ($LASTEXITCODE -ne 0) {
    throw "Docker Compose est indisponible."
}

# Vérifier le fichier Compose
if (
    -not (Test-Path "docker-compose.yml") -and
    -not (Test-Path "compose.yml")
) {
    throw "Fichier Docker Compose introuvable."
}

Write-Host "[1/3] Vérification de la configuration..."
docker compose config --quiet
if ($LASTEXITCODE -ne 0) {
    throw "Configuration Docker invalide."
}

Write-Host "[2/3] Démarrage des services..."
docker compose up -d
if ($LASTEXITCODE -ne 0) {
    throw "Impossible de démarrer les services."
}

Write-Host "[3/3] Vérification du pipeline E2E..."
python integration/verify_pipeline.py
if ($LASTEXITCODE -ne 0) {
    throw "La vérification E2E a échoué."
}

Write-Host "=============================================="
Write-Host " SCENARIO E2E TERMINE AVEC SUCCES"
Write-Host "=============================================="
