docker compose up -d namenode datanode1 datanode2 zookeeper kafka postgres spark-master spark-worker superset
docker compose rm -sf hive-server
docker compose up -d hive-server
Write-Host "Attente de Hive..."
do {
    Start-Sleep 10
    docker exec hive-server beeline -u jdbc:hive2://localhost:10000 -e "SELECT 1" *> $null
} until ($LASTEXITCODE -eq 0)
docker cp hive/create_tables.hql hive-server:/tmp/create_tables.hql
docker exec hive-server beeline -u jdbc:hive2://localhost:10000 -f /tmp/create_tables.hql
Write-Host "Pret : http://localhost:8089"