# Architecture technique

## Vue globale

```mermaid
flowchart TB
  subgraph Sources["Sources exclusivement synthétiques"]
    GEN["Générateur chunked"]
    PROD["Producteur Kafka"]
  end
  subgraph Batch["Chemin Batch"]
    FILES["CSV / JSONL locaux"] --> RAW["HDFS Raw immuable"]
    RAW --> BRONZE["Bronze Parquet + métadonnées"]
    BRONZE --> SILVER["Silver typé et valide"]
    BRONZE --> QUAR["Quarantaine + raisons"]
    SILVER --> GOLD["Gold KPI"]
    QUAR --> GOLD
  end
  subgraph Stream["Chemin Streaming"]
    KAFKA["Kafka KRaft — 3 partitions"] --> STRUCT["Structured Streaming"]
    STRUCT --> SBRONZE["Bronze streaming"]
    STRUCT --> SGOLD["Gold fenêtres 5 min"]
    STRUCT --> ALERTS["Kafka industrial-alerts"]
    ALERTS --> NOTIFIER["Service notification"]
    NOTIFIER --> MAIL["E-mail Mailpit"]
    NOTIFIER --> NDB["Historique SQLite"]
  end
  GEN --> FILES
  GEN --> PROD --> KAFKA
  GOLD --> SQL["Spark SQL"]
  GOLD --> DASH["Streamlit"]
  GOLD --> BENCH["Benchmarks"]
  SGOLD --> DASH
  NDB --> DASH
```

Cette topologie est distribuée **logiquement** entre conteneurs, mais tous partagent le même HP ZBook. Une panne du PC affecte donc toutes les répliques.

## Pipeline Batch

```mermaid
sequenceDiagram
  participant G as Générateur hôte
  participant N as NameNode
  participant D as DataNodes
  participant S as Cluster Spark
  participant M as Manifestes
  G->>N: dépôt sans transformation
  N->>D: blocs Raw répliqués ×2
  S->>D: lecture Raw CSV
  S->>D: écriture Bronze Parquet partitionné
  S->>D: Silver valide + Quarantaine
  S->>D: Gold horaires et quotidiens
  S->>M: volumes durées statuts paramètres
```

Raw conserve les octets d’origine. Bronze conserve d’abord les valeurs source en chaînes, ajoute la provenance et écrit Parquet partitionné par date événement. Silver applique les casts et règles avec fonctions Spark natives ; toute ligne ayant au moins une erreur est écrite en quarantaine avec les raisons. Gold agrège seulement Silver et réintègre les comptes de rejets pour la qualité.

## Pipeline streaming

```mermaid
flowchart LR
  P["Producteur avec event time"] --> T["Topic industrial-measurements"]
  T --> J["Parsing JSON et schéma explicite"]
  J --> B["Bronze append + checkpoint"]
  J --> W["Watermark 10 min"] --> F["Fenêtres 5 min"]
  F --> G["Gold streaming append + checkpoint"]
  G --> K["Débit latences production puissance température alarmes"]
  J --> A["Règles d'alerte configurées"]
  A --> AT["Topic industrial-alerts"]
  AT --> N["Déduplication et livraison SMTP"]
```

`timestamp` est l’event time contenu dans l’événement ; `processing_time` est l’instant de traitement Spark. La latence est leur différence, bornée à zéro. Le watermark fixe jusqu’où Spark conserve l’état des fenêtres pour accepter des événements tardifs. Un checkpoint HDFS distinct par requête stocke offsets et état ; le supprimer change la sémantique de reprise et doit être volontaire.

Les règles d’alerte évaluent alarm_count, la température et la vibration. Spark publie les événements déclenchés dans un topic séparé. Le service de notification les regroupe pendant un cooldown, les conserve dans SQLite et envoie les niveaux WARNING/CRITICAL par SMTP. Mailpit capture les e-mails de la démonstration sans envoi externe. Le centre Streamlit permet l’acquittement et la résolution.

## HDFS

```mermaid
flowchart TB
  C["Clients HDFS"] --> N["NameNode : namespace et métadonnées"]
  N -. localisation des blocs .-> D1["DataNode 1 : blocs"]
  N -. localisation des blocs .-> D2["DataNode 2 : blocs"]
  D1 <--> |"pipeline de réplication ×2"| D2
  V1["Volume Docker DN1"] --> D1
  V2["Volume Docker DN2"] --> D2
```

Le NameNode ne stocke pas les données métier : il gère le namespace, les permissions et la localisation des blocs. Les DataNodes stockent les blocs dans des volumes Docker distincts. Le facteur 2 démontre la réplication ; il ne protège pas contre la perte du PC ou du disque physique commun. HDFS diffère d’un dossier local par son namespace distribué, ses blocs, sa réplication et son accès réseau.

## Cluster Spark

```mermaid
flowchart TB
  DR["Driver spark-submit — 1 Gio"] --> M["Spark Master"]
  M --> W1["Worker 1 — 2 cœurs / 1,5 Gio"]
  M --> W2["Worker 2 — 2 cœurs / 1,5 Gio"]
  W1 --> H["HDFS"]
  W2 --> H
  UI["Spark UI 8080 / 8081 / 8082"] -. observation .-> M
```

Une `SparkSession` construit des DataFrames distribués. Les transformations sont paresseuses : elles composent un plan jusqu’à une action (`count`, `write`, `first`). Les filtres et projections sont généralement *narrow* ; `groupBy`, `join`, `repartition` sont *wide* et peuvent provoquer un shuffle. Le projet évite `collect()`, `toPandas()` et les UDF Python sur les grands jeux. `persist(MEMORY_AND_DISK)` n’est utilisé que lorsque Silver est relu pour plusieurs agrégats Gold.

Parquet réduit les E/S par compression et projection de colonnes. Les partitions `event_year/event_month/event_day` permettent le partition pruning ; les filtres Parquet permettent aussi le predicate pushdown. `explain()` est exposé par le lanceur SQL afin d’observer les plans.

## Flux médaillon et invariants

```mermaid
stateDiagram-v2
  [*] --> Raw: octets sources
  Raw --> Bronze: schéma source + provenance
  Bronze --> Silver: toutes règles valides
  Bronze --> Quarantaine: au moins une règle ERROR
  Silver --> Gold: agrégations métier
  Quarantaine --> Gold: compte des rejets
  Gold --> [*]: SQL dashboard benchmark
```

- `Raw rows = Bronze rows`.
- `Bronze rows = Silver valid rows + Quarantine rows`.
- `weighted_specific_energy = SUM(energy) / SUM(production)` si la production est positive.
- `availability_rate = RUNNING / (RUNNING + STOPPED + IDLE)` ; la maintenance planifiée est exclue du temps requis, tandis qu’IDLE reste un temps disponible non productif.

## Choix Kafka, Hive et Lakehouse

Kafka 3.9.2 fonctionne en KRaft, sans ZooKeeper. Un broker suffit à la démonstration locale ; le facteur de réplication du topic est donc 1 et ne fournit pas de haute disponibilité Kafka. Les trois partitions autorisent le parallélisme logique.

Hive n’apporte pas ici assez de valeur face à son coût mémoire : les tables externes Parquet sont recréées par `sql/create_tables.sql` avec Spark SQL et `MSCK REPAIR TABLE`. Ce catalogue n’est pas un métastore d’entreprise persistant. Delta Lake, Iceberg et Hudi ne sont pas ajoutés : aucune exigence ACID, time travel ou concurrence d’écritures ne justifie leur coût avant stabilisation du socle. L’appellation correcte reste **Data Lake industriel avec architecture médaillon**.

Pour la restitution, Streamlit a été retenu : il est versionnable avec le projet, lit directement les petits exports Gold et ajoute un seul conteneur de 512 Mio. Superset apporterait une exploration BI et une gestion de rôles plus riche, mais aussi base de métadonnées et services supplémentaires. Power BI offre une excellente restitution bureautique, mais sa dépendance desktop et son automatisation moins portable réduisent la reproductibilité Docker. Le dashboard reste volontairement une couche légère, pas le cœur du projet.

## Budget mémoire mesuré

| Élément | Limite Compose |
|---|---:|
| NameNode | 768 Mio |
| 2 DataNodes | 2 × 512 Mio |
| Spark Master | 512 Mio |
| 2 Spark Workers | 2 × 1 792 Mio |
| Kafka | 1 024 Mio |
| Driver Spark ponctuel | 1 536 Mio |
| Dashboard | 512 Mio |
| Notification service | 256 Mio |
| Mailpit | 256 Mio |

Les services persistants avec le dashboard et les notifications totalisent environ 7,75 Gio de plafonds. Avec le Driver Spark ponctuel, le maximum simultané atteint environ 9,25 Gio, laissant une marge à Windows, Docker Desktop, WSL2 et aux caches sur les 15,84 Gio réels. Les limites sont des plafonds et non une réservation garantie.
