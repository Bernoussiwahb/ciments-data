# Tests d’intégration

## Batch bout en bout

`run_pipeline_smoke.ps1` crée un `batch_id` unique, puis exécute réellement : génération → validation → HDFS Raw → Bronze → validation Bronze → Silver/Quarantaine → validation Silver → Gold → validation Gold → Spark SQL.

```powershell
.\tests\integration\run_pipeline_smoke.ps1 -Rows 2000
```

Le script s’arrête au premier code non nul et ne supprime aucun lot existant. Les rapports sont écrits sous `manifests/validation/` et restent ignorés par Git.

## Infrastructure Spark/HDFS

Le job `spark_hdfs_smoke.py` écrit 1 000 lignes repartitionnées dans HDFS, les relit et vérifie le compte et la somme des identifiants. Il doit être lancé avec deux Workers visibles :

```powershell
docker compose --profile tools run --rm spark-submit "/opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/project/tests/integration/spark_hdfs_smoke.py --output hdfs://namenode:9000/tests/spark-hdfs-smoke --overwrite"
```

## Kafka et Structured Streaming

Ce test nécessite deux terminaux et reste volontairement piloté par le runbook afin d’observer les offsets, le watermark et les checkpoints. Utiliser une destination et un checkpoint uniques, envoyer un nombre borné de messages, puis lancer `validate_streaming_spark.py --expected-messages <N>`. Le test réel de référence du 2026-08-13 a validé 80 lignes Bronze et 62 agrégats Gold ; cette information vient des manifestes, pas d’un fixture.

## Couverture des contrats

| Contrat | Mécanisme |
|---|---|
| génération → Batch | validateur local + nombre exact |
| Batch → HDFS | hashes, tailles et lignes dans le manifeste ingestion |
| HDFS → Bronze | `validate_bronze_spark.py` |
| Bronze → Silver | schéma, règles et conservation avec Quarantaine |
| Silver → Gold | recalcul indépendant production/énergie/comptes |
| Spark SQL | bootstrap + requêtes mesurées dans la même session |
| producer → Kafka | accusés d’envoi et offsets du topic |
| Kafka → Structured Streaming | compte Bronze, schéma métriques et checkpoints HDFS |

