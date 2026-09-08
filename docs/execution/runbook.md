# Guide d’exécution PowerShell

Toutes les commandes hôte partent de `C:\ciments_big_data`. Les chemins `/opt/project/...` sont des chemins **dans les conteneurs**. Utiliser un `batch-id` neuf, ou ajouter `--overwrite` uniquement quand le remplacement du lot est voulu.

## Génération et validation locale

```powershell
$BatchId = 'demo-10k'
$LocalData = 'data\generated\demo-10k'
.\.venv\Scripts\python.exe simulation\generate_large_dataset.py --rows 10000 --equipment-count 18 --site-count 2 --start-date 2026-01-01T00:00:00Z --end-date 2026-01-31T23:59:00Z --frequency 1min --batch-size 2000 --output-format csv --output-dir $LocalData --files 4 --seed 2026 --invalid-rate 0.02 --overwrite
.\.venv\Scripts\python.exe simulation\validate_generated_data.py --input-dir $LocalData --frequency-seconds 60 --batch-size 2000 --report "manifests\validation\$BatchId-generator.json"
```

Le générateur conserve seulement un chunk et un état par équipement. `--files` distribue exactement les lignes entre plusieurs fichiers. CSV et JSONL sont supportés.

## Raw HDFS

```powershell
docker compose --profile tools run --rm spark-submit "/opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/project/src/ingestion/ingest_batch_to_hdfs.py --input-dir /opt/project/data/generated/demo-10k --pattern 'measurements_part_*.*' --hdfs-output hdfs://namenode:9000/data/raw/measurements --batch-id $BatchId --overwrite"
docker compose exec namenode hdfs dfs -ls "/data/raw/measurements/batch_id=$BatchId"
docker compose exec namenode hdfs fsck "/data/raw/measurements/batch_id=$BatchId" -files -blocks -locations
```

L’ingestion utilise Spark en mode binaire pour copier les octets et vérifier SHA-256, taille et nombre de lignes ; aucune transformation du Raw n’est appliquée.

## Bronze et validation

```powershell
docker compose --profile tools run --rm spark-submit "/opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.cores.max=4 --conf spark.executor.cores=1 --conf spark.executor.memory=1024m /opt/project/src/bronze/build_bronze_spark.py --input hdfs://namenode:9000/data/raw/measurements/batch_id=$BatchId --output hdfs://namenode:9000/data/bronze/measurements --source-format csv --batch-id $BatchId --overwrite"
docker compose --profile tools run --rm spark-submit "/opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/project/src/bronze/validate_bronze_spark.py --raw-input hdfs://namenode:9000/data/raw/measurements/batch_id=$BatchId --bronze-input hdfs://namenode:9000/data/bronze/measurements/batch_id=$BatchId --source-format csv --report /opt/project/manifests/validation/$BatchId-bronze.json"
```

## Silver, quarantaine et validation

```powershell
docker compose --profile tools run --rm spark-submit "/opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.cores.max=4 --conf spark.executor.cores=1 --conf spark.executor.memory=1024m /opt/project/src/silver/build_silver_spark.py --input hdfs://namenode:9000/data/bronze/measurements/batch_id=$BatchId --silver-output hdfs://namenode:9000/data/silver/measurements --quarantine-output hdfs://namenode:9000/data/quarantine/measurements --batch-id $BatchId --frequency-seconds 60 --overwrite"
docker compose --profile tools run --rm spark-submit "/opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/project/src/silver/validate_silver_spark.py --bronze-input hdfs://namenode:9000/data/bronze/measurements/batch_id=$BatchId --silver-input hdfs://namenode:9000/data/silver/measurements/batch_id=$BatchId --quarantine-input hdfs://namenode:9000/data/quarantine/measurements/batch_id=$BatchId --frequency-seconds 60 --report /opt/project/manifests/validation/$BatchId-silver.json"
```

## Gold et validation

```powershell
docker compose --profile tools run --rm spark-submit "/opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.cores.max=4 --conf spark.executor.cores=1 --conf spark.executor.memory=1024m /opt/project/src/gold/build_gold_spark.py --silver-input hdfs://namenode:9000/data/silver/measurements/batch_id=$BatchId --quarantine-input hdfs://namenode:9000/data/quarantine/measurements/batch_id=$BatchId --output hdfs://namenode:9000/data/gold --batch-id $BatchId --frequency-seconds 60 --overwrite"
docker compose --profile tools run --rm spark-submit "/opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/project/src/gold/validate_gold_spark.py --silver-input hdfs://namenode:9000/data/silver/measurements/batch_id=$BatchId --quarantine-input hdfs://namenode:9000/data/quarantine/measurements/batch_id=$BatchId --gold-root hdfs://namenode:9000/data/gold --batch-id $BatchId --report /opt/project/manifests/validation/$BatchId-gold.json"
```

Gold produit `gold_equipment_hourly_kpi`, `gold_equipment_daily_kpi`, `gold_site_daily_kpi`, `gold_data_quality_daily`, `gold_alarms_daily` et `gold_pipeline_performance`. `gold_streaming_metrics` vient du pipeline streaming.

## Spark SQL

```powershell
docker compose --profile tools run --rm spark-submit "/opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/project/src/gold/run_spark_sql.py --bootstrap-file /opt/project/sql/create_tables.sql --file /opt/project/sql/kpi_queries.sql --show-rows 20 --explain"
docker compose --profile tools run --rm spark-submit "/opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/project/src/gold/run_spark_sql.py --bootstrap-file /opt/project/sql/create_tables.sql --file /opt/project/sql/quality_queries.sql --show-rows 20"
```

Le bootstrap crée les tables externes et exécute `MSCK REPAIR TABLE` pour découvrir les lots. Chaque instruction mesurée est enregistrée dans le manifeste ; un résultat SQL affiché provient de cette session, jamais d’une constante du code.

## Kafka et Structured Streaming

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic industrial-measurements --partitions 3 --replication-factor 1
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic industrial-alerts --partitions 3 --replication-factor 1
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic industrial-alerts-dlq --partitions 3 --replication-factor 1
```

Terminal A :

```powershell
$StreamId = Get-Date -Format 'yyyyMMdd-HHmmss'
docker compose --profile tools run --rm spark-submit "/opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8 --conf spark.jars.ivy=/tmp/.ivy2 /opt/project/src/streaming/process_measurements_stream.py --starting-offsets latest --watermark '10 minutes' --window '5 minutes' --trigger '10 seconds' --bronze-output hdfs://namenode:9000/data/bronze/streaming_measurements/$StreamId --metrics-output hdfs://namenode:9000/data/gold/gold_streaming_metrics/$StreamId --checkpoint-root hdfs://namenode:9000/checkpoints/industrial_stream/$StreamId --run-seconds 90"
```

Terminal B, lancé pendant les 90 secondes :

```powershell
.\.venv\Scripts\python.exe simulation\stream_measurements.py --messages 200 --messages-per-second 20 --equipment-count 18 --site-count 2 --seed 2026 --invalid-rate 0 --late-event-rate 0.10 --late-by-seconds 900 --event-time-step-seconds 60
```

Validation, en remplaçant `$StreamId` par la valeur affichée dans le terminal A :

```powershell
docker compose --profile tools run --rm spark-submit "/opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/project/src/streaming/validate_streaming_spark.py --bronze-input hdfs://namenode:9000/data/bronze/streaming_measurements/$StreamId --metrics-input hdfs://namenode:9000/data/gold/gold_streaming_metrics/$StreamId --expected-messages 200"
```

Réutiliser un checkpoint reprend les offsets. Pour rejouer depuis `earliest`, choisir un nouveau `$StreamId`; ne pas supprimer silencieusement un checkpoint existant.

Le job publie aussi les dépassements configurés dans `industrial-alerts`. Le service de notification consomme ce topic indépendamment de Spark. Utiliser `--disable-alerts` uniquement pour un test streaming qui ne doit produire aucune notification.

## Notifications

Démarrer le service, Mailpit et le dashboard avec leurs dépendances :

```powershell
docker compose --profile dashboard up -d --build
Invoke-RestMethod http://localhost:8085/health
Start-Process http://localhost:8501
Start-Process http://localhost:8025
```

Test déterministe du transport Kafka, de la persistance SQLite et de l’e-mail :

```powershell
docker compose exec notification-service python /opt/project/simulation/publish_test_alert.py --bootstrap-servers kafka:29092
Invoke-RestMethod http://localhost:8085/stats
```

L’alerte apparaît dans le centre Streamlit et l’e-mail dans Mailpit. Une répétition de la même règle et du même équipement pendant 600 secondes est regroupée dans l’incident ouvert. Résoudre l’incident depuis Streamlit avant de rejouer la commande si un nouvel e-mail est attendu.

La démonstration complète de détection Spark consiste à lancer les terminaux A et B de la section précédente. Les seuils de température et vibration sont définis dans `config/notifications.yml`.

## Dashboard

```powershell
docker compose --profile tools run --rm spark-submit "/opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/project/src/gold/export_gold_for_dashboard.py --gold-root hdfs://namenode:9000/data/gold --streaming-metrics hdfs://namenode:9000/data/gold/gold_streaming_metrics --output file:///opt/project/data/dashboard"
docker compose --profile dashboard up -d --build
Invoke-RestMethod http://localhost:8501/_stcore/health
Invoke-RestMethod http://localhost:8085/health
Start-Process http://localhost:8501
```

## Benchmarks

Le protocole, les limites et la commande complète sont dans `docs/benchmarks/results.md`. Arrêter un Worker pour le scénario 1 Worker, vérifier l’UI Master, exécuter, puis le redémarrer. Ne pas déduire le nombre de Workers de la simple configuration : l’observer réellement.
