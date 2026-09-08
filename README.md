# Plateforme Big Data industrielle locale

**Conception et mise en œuvre d’une plateforme Big Data industrielle pour l’ingestion, le stockage distribué et l’analyse des données de production**

*Développement d’un cluster local conteneurisé utilisant Hadoop HDFS, Apache Spark et Apache Kafka.*

Projet de stage de **Wahb Bernousi**, EMSI, année 2025-2026. Encadrement : Ghezlane Halhoul Merabet et Hamza Benhadou. Organisme d’accueil : Ciments du Maroc.

> Ce dépôt est un **prototype Big Data local conteneurisé utilisant exclusivement des données industrielles synthétiques inspirées d’un contexte de cimenterie**. Il n’utilise aucune donnée interne ou officielle de Ciments du Maroc, n’est pas déployé en production et ne représente pas un cluster physique multi-machine. Il ne contient aucun modèle de Machine Learning ou d’intelligence artificielle.

## Problématique et objectifs

Comment concevoir, sur une infrastructure locale conteneurisée, une plateforme Big Data fiable, reproductible et évolutive permettant d’ingérer des données industrielles synthétiques en mode batch et en temps réel, de les stocker dans un système distribué, de les transformer avec Apache Spark, d’en contrôler la qualité et de produire des indicateurs analytiques mesurables ?

Le prototype démontre concrètement : génération chunked multi-fichiers, HDFS répliqué sur deux DataNodes logiques, calcul distribué sur deux Spark Workers, couches Raw/Bronze/Silver/Quarantaine/Gold, Spark SQL, Kafka KRaft, Structured Streaming avec event time/watermark/fenêtres/checkpoints, notifications événementielles avec déduplication et e-mail local, tests, manifestes, benchmarks réels et dashboard Streamlit.

## Architecture

```mermaid
flowchart LR
  G["Générateur synthétique"] --> F["Fichiers CSV / JSONL"]
  G --> P["Producteur Kafka"]
  F --> R["HDFS Raw"] --> B["Bronze Parquet"] --> S["Silver valide"] --> O["Gold KPI"]
  B --> Q["Quarantaine"] --> O
  P --> K["Kafka KRaft"] --> SS["Spark Structured Streaming"]
  SS --> SB["Bronze streaming"]
  SS --> SM["Gold streaming"]
  SS --> AK["Kafka industrial-alerts"]
  AK --> NS["Service de notification"]
  NS --> MP["E-mails Mailpit"]
  NS --> D
  O --> SQL["Spark SQL"]
  O --> D["Dashboard Streamlit"]
  O --> BM["Benchmarks"]
```

Il s’agit d’un **Data Lake industriel avec architecture médaillon**, pas d’un Lakehouse transactionnel. Spark SQL fournit le catalogue temporaire nécessaire ; Hive n’est volontairement pas ajouté afin de préserver la fiabilité et le budget mémoire du PC local. Les choix détaillés figurent dans [l’architecture](docs/architecture/architecture.md).

## Stack vérifiée

| Composant | Version / mode |
|---|---|
| Hadoop HDFS | 3.4.2, Java 11, 1 NameNode + 2 DataNodes |
| Apache Spark / PySpark | 3.5.8, Scala 2.12, Java 17, 1 Master + 2 Workers |
| Apache Kafka | 3.9.2, KRaft, 1 broker, topic à 3 partitions |
| Python hôte | 3.12.10 pour génération, validation locale et producteur |
| Docker | 29.6.1 ; Compose 5.2.0 ; Docker Desktop/WSL2 |
| Dashboard | Streamlit 1.60.0 |
| Notifications | Service Python, SQLite, SMTP Mailpit |

La machine auditée dispose réellement de 15,84 Gio de RAM et 12 processeurs logiques ; les limites Compose restent sous 8 Gio. Voir [la matrice de compatibilité](docs/architecture/version_compatibility.md).

## Prérequis et installation

- Windows 11, PowerShell, Git, Docker Desktop avec backend WSL2 ;
- au moins 12 Gio de RAM et 15 Gio d’espace libre pour l’essai à 1 million de lignes ;
- Python 3.11 ou 3.12 côté hôte.

```powershell
Set-Location C:\ciments_big_data
Copy-Item .env.example .env
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
docker compose config --quiet
docker compose build
docker compose up -d namenode datanode-1 datanode-2 spark-master spark-worker-1 spark-worker-2 kafka
docker compose ps
```

Interfaces : NameNode <http://localhost:9870>, Spark Master <http://localhost:8080>, Workers <http://localhost:8081> et <http://localhost:8082>, notifications <http://localhost:8085> et boîte e-mail Mailpit <http://localhost:8025>. Le guide complet est dans [installation PowerShell](docs/installation/windows_powershell.md).

## Parcours Batch reproductible

Générer et valider 10 000 lignes sans conserver le dataset complet en mémoire :

```powershell
.\.venv\Scripts\python.exe simulation\generate_large_dataset.py --rows 10000 --equipment-count 18 --site-count 2 --start-date 2026-01-01T00:00:00Z --end-date 2026-01-31T23:59:00Z --frequency 1min --batch-size 2000 --output-format csv --output-dir data\generated\demo_10k --files 4 --seed 2026 --invalid-rate 0.02 --overwrite
.\.venv\Scripts\python.exe simulation\validate_generated_data.py --input-dir data\generated\demo_10k --report manifests\validation\demo_10k.json
docker compose --profile tools run --rm spark-submit "/opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/project/src/ingestion/ingest_batch_to_hdfs.py --input-dir /opt/project/data/generated/demo_10k --hdfs-output hdfs://namenode:9000/data/raw/measurements --batch-id demo-10k --overwrite"
```

Les traitements Spark s’exécutent dans l’image du projet. La commande générique est :

```powershell
docker compose --profile tools run --rm spark-submit "/opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.cores.max=4 --conf spark.executor.cores=1 --conf spark.executor.memory=1024m /opt/project/<script.py> <arguments>"
```

Les commandes exactes pour Bronze, Silver, Gold, leurs validateurs et Spark SQL sont regroupées dans [le guide d’exécution](docs/execution/runbook.md). Toute exécution écrit un manifeste JSON réel dans `manifests/`.

## Streaming Kafka → Spark

Créer le topic puis démarrer le consommateur dans un premier terminal :

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic industrial-measurements --partitions 3 --replication-factor 1
docker compose --profile tools run --rm spark-submit "/opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8 --conf spark.jars.ivy=/tmp/.ivy2 /opt/project/src/streaming/process_measurements_stream.py --starting-offsets latest --run-seconds 90"
```

Dans un second terminal :

```powershell
.\.venv\Scripts\python.exe simulation\stream_measurements.py --messages 200 --messages-per-second 20 --late-event-rate 0.10 --late-by-seconds 900 --event-time-step-seconds 60
```

Le consommateur applique un watermark de 10 minutes, des fenêtres de 5 minutes et deux checkpoints HDFS. Le [runbook](docs/execution/runbook.md) explique aussi la réinitialisation volontaire des checkpoints.

## SQL, benchmarks et dashboard

```powershell
docker compose --profile tools run --rm spark-submit "/opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/project/src/gold/run_spark_sql.py --bootstrap-file /opt/project/sql/create_tables.sql --file /opt/project/sql/kpi_queries.sql --explain"
docker compose --profile dashboard up -d --build
Start-Process http://localhost:8501
Start-Process http://localhost:8025
```

Les résultats factuels 1M/5M/10M sont dans [benchmark_results.csv](benchmarks/results/benchmark_results.csv) et le graphique n’est construit que depuis les lignes `SUCCESS`. Le volume 20M non exécuté reste explicitement `NOT_EXECUTED` dans [le rapport de benchmark](docs/benchmarks/results.md).

## Tests et contrôles

```powershell
.\.venv\Scripts\python.exe -m pytest tests\unit -q
docker compose config --quiet
docker compose exec namenode hdfs dfsadmin -report
Invoke-RestMethod http://localhost:8080/json
Invoke-RestMethod http://localhost:8501/_stcore/health
Invoke-RestMethod http://localhost:8085/health
```

Les validateurs d’intégration Spark sont des programmes séparés et retournent un code non nul si un invariant échoue : Raw = Bronze, Silver + Quarantaine = Bronze, puis recalcul indépendant des principaux agrégats Gold.

## Arrêt et nettoyage

```powershell
docker compose --profile dashboard stop dashboard
docker compose stop
```

`docker compose down --volumes` supprime les volumes HDFS et Kafka : ne l’utiliser que si cette destruction est réellement voulue. Les données volumineuses, `.env`, logs, checkpoints, manifestes et exports de travail sont ignorés par Git.

## Documentation

- [Cadrage](docs/cadrage/project_scope.md)
- [Architecture et diagrammes](docs/architecture/architecture.md)
- [Dictionnaire des données](docs/data_dictionary/data_dictionary.csv)
- [Règles qualité](docs/quality/quality_rules.md)
- [Système de notifications](docs/notifications/architecture.md)
- [Installation](docs/installation/windows_powershell.md)
- [Exécution](docs/execution/runbook.md)
- [Benchmarks](docs/benchmarks/results.md)
- [Journal de preuves](docs/reports/project_progress.md)
- [Plan du rapport](report/report_draft.md)
- [Soutenance](docs/soutenance/plan_slides.md)
