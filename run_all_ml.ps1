# Lance TOUT le module ML d'un coup (PowerShell / Windows).
# Usage : .\run_all_ml.ps1 [-Rows 20000]
# Si Windows bloque le script : powershell -ExecutionPolicy Bypass -File .\run_all_ml.ps1
param([int]$Rows = 20000)
$ErrorActionPreference = "Continue"

function Step($t) { Write-Host "`n=== $t ===" -ForegroundColor Cyan }
function Check($what) {
    if ($LASTEXITCODE -ne 0) {
        Write-Host "`nECHEC a l'etape : $what" -ForegroundColor Red
        Write-Host "Copiez le message d'erreur ci-dessus avant de continuer."
        exit 1
    }
}
# Un conteneur Hive arrete ne redemarre pas (schema Derby deja present). On le recree :
# les tables sont EXTERNES, les donnees restent dans HDFS.
function EnsureHive {
    $running = docker inspect -f "{{.State.Running}}" hive-server 2>$null
    if ($running -eq "false") {
        Write-Host "  Hive est arrete : recreation du conteneur (donnees HDFS conservees)"
        docker compose rm -sf hive-server *> $null
    }
    docker compose up -d hive-server
}
$hive = @("exec", "hive-server", "beeline", "-u", "jdbc:hive2://localhost:10000")
$submit = @("exec", "spark-master", "/opt/spark/bin/spark-submit", "--master", "spark://spark-master:7077",
            "--conf", "spark.jars.ivy=/tmp/.ivy", "--conf", "spark.hadoop.dfs.replication=2")

Step "1/8 Demarrage de Hadoop"
docker compose up -d namenode datanode1 datanode2 resourcemanager nodemanager; Check "demarrage Hadoop"
$ok = $false
for ($i = 1; $i -le 30; $i++) {
    $r = docker exec namenode hdfs dfsadmin -report 2>$null | Out-String
    if ($r -match "Live datanodes \(2\)") { $ok = $true; break }
    Write-Host "  attente des 2 DataNodes ($i/30)..."; Start-Sleep -Seconds 10
}
if (-not $ok) { Write-Host "Les 2 DataNodes ne sont pas actifs (http://localhost:9870)" -ForegroundColor Red; exit 1 }
docker exec namenode hdfs dfsadmin -safemode wait

Step "2/8 Dossiers HDFS"
docker exec namenode hdfs dfs -mkdir -p /data/ml /data/models /data/processed /user/hive/warehouse; Check "dossiers HDFS"
docker exec namenode hdfs dfs -chmod -R 777 /data /user; Check "droits HDFS"

Step "3/8 Demarrage de Spark et Hive"
docker compose up -d spark-master spark-worker; Check "demarrage Spark"
EnsureHive; Check "demarrage Hive"

Step "4/8 Tables Hive (attente de HiveServer2, jusqu'a 5 min)"
docker cp hive/create_tables.hql hive-server:/tmp/create_tables.hql
$ok = $false
for ($i = 1; $i -le 30; $i++) {
    docker @hive -f /tmp/create_tables.hql *> $null
    if ($LASTEXITCODE -eq 0) { $ok = $true; Write-Host "  tables creees"; break }
    Write-Host "  Hive pas pret ($i/30)..."; Start-Sleep -Seconds 10
}
if (-not $ok) { docker @hive -f /tmp/create_tables.hql; Write-Host "Creation des tables Hive impossible" -ForegroundColor Red; exit 1 }

Step "5/8 numpy dans le conteneur Spark"
docker exec spark-master python3 -c "import numpy" 2>$null
if ($LASTEXITCODE -ne 0) {
    docker exec -u root spark-master pip3 install numpy; Check "installation de numpy"
}
Write-Host "  numpy ok"

Step "6/8 Dataset client ($Rows clients)"
docker @submit /opt/ml/job_generate_churn_dataset.py --rows $Rows; Check "generation du dataset"

Step "7/8 Entrainement et scoring (plusieurs minutes)"
docker @submit /opt/ml/job_train_churn_model.py --quick; Check "entrainement"
docker @submit /opt/ml/job_score_churn_ml.py; Check "scoring"

# Hive peut s'etre arrete pendant les jobs Spark (manque de memoire) : on le relance.
Write-Host "  (re)demarrage de Hive et attente..."
EnsureHive
$ok = $false
for ($i = 1; $i -le 30; $i++) {
    docker @hive -e "SELECT 1" *> $null
    if ($LASTEXITCODE -eq 0) { $ok = $true; break }
    Write-Host "  Hive pas pret ($i/30)..."; Start-Sleep -Seconds 10
}
if (-not $ok) {
    docker logs hive-server --tail 30
    Write-Host "Hive ne repond pas (voir les logs ci-dessus ; augmenter la memoire de Docker)" -ForegroundColor Red; exit 1
}
docker cp hive/create_tables.hql hive-server:/tmp/create_tables.hql
docker @hive -f /tmp/create_tables.hql; Check "recreation des tables Hive"
docker @hive -e "MSCK REPAIR TABLE telecom.churn_ml_predictions;"; Check "reparation des partitions Hive"

Step "8/8 Verifications"
docker exec namenode hdfs dfs -ls /data/models/churn_model_v1; Check "modele absent de HDFS"
docker @hive -e "SELECT model_name, is_best, ROUND(test_auc_roc,3) auc, ROUND(test_precision,3) prec, ROUND(test_recall,3) rappel, meets_criteria FROM telecom.churn_model_metrics;"
docker @hive -e "SELECT risk_level, COUNT(*) FROM telecom.churn_ml_predictions GROUP BY risk_level;"

Write-Host "`nTERMINE. Rapport : docs/ml/metrics_report.md" -ForegroundColor Green