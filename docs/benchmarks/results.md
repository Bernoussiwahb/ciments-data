# Benchmarks : protocole et résultats factuels

## Règle de preuve

Une ligne `SUCCESS` de `benchmarks/results/benchmark_results.csv` est écrite seulement après l’action Spark. Le graphique `benchmarks/charts/benchmark_duration.svg` est généré uniquement depuis ces lignes. Aucune durée n’est extrapolée. Les volumes absents sont `NOT_EXECUTED`.

## Environnement de mesure

- Date : 2026-08-13 ; hôte Windows/WSL2, Intel Core i7-9750H, 12 processeurs logiques, 15,84 Gio de RAM.
- Spark 3.5.8, exécuteurs 1 cœur / 1 Gio, `spark.sql.shuffle.partitions=8`.
- HDFS 3.4.2 avec deux DataNodes et réplication 2.
- Dataset synthétique seed 2026 : 1 000 000 lignes, 90 équipements, 3 sites, huit fichiers CSV, 2 % d’injections invalides.
- CSV HDFS : 208,794 Mio ; Bronze Parquet partitionné : 80,021 Mio.

Les mesures incluent la planification, les E/S HDFS et l’action, avec un cluster déjà démarré. Elles ne constituent pas un benchmark matériel universel. Un seul passage par scénario a été réalisé : les conclusions sont indicatives, sans intervalle de confiance.

## Matrice d’exécution

| Volume | Génération/Batch | CSV vs Parquet | 1 vs 2 Workers | partitionné vs non partitionné | Statut |
|---:|---|---|---|---|---|
| 10 000 | Oui, validation fonctionnelle | Non ciblé | Non ciblé | Non ciblé | `VALIDATED` fonctionnel |
| 1 000 000 | Oui, bout en bout | Oui | Oui | Oui | `SUCCESS` |
| 5 000 000 | Non | Non | Non | Non | `NOT_EXECUTED` |
| 10 000 000 | Non | Non | Non | Non | `NOT_EXECUTED` |
| 20 000 000 | Non, conditionnel à la machine | Non | Non | Non | `NOT_EXECUTED` |

Les volumes 5M/10M/20M ne sont donc pas présentés comme testés. La RAM réelle auditée était environ deux fois inférieure aux 32 Gio annoncés et la priorité a été donnée à la preuve bout en bout et aux variantes du volume 1M.

## Durées réelles principales

| Scénario | Durée (s) | Débit (lignes/s) |
|---|---:|---:|
| CSV scan + agrégation, 1 Worker | 7,561 | 132 257 |
| CSV scan + agrégation, 2 Workers | 5,580 | 179 207 |
| Parquet scan + agrégation, 1 Worker | 1,664 | 600 876 |
| Parquet scan + agrégation, 2 Workers | 1,214 | 823 436 |
| Parquet write non partitionné, 1 Worker | 23,903 | 41 836 |
| Parquet write non partitionné, 2 Workers | 14,524 | 68 850 |

Sur cette exécution, Parquet a été environ 4,60 fois plus rapide que CSV avec deux Workers pour la même agrégation, et occupait 38,3 % de la taille CSV (réduction d’environ 61,7 %). Passer d’un à deux Workers a réduit le scan CSV de 26,2 % et l’écriture Parquet de 39,2 %. Ce sont des observations de ce run, pas une garantie linéaire de scalabilité.

Le filtre partitionné sur `event_day=1` a pris 0,889 s avec deux Workers, contre 1,090 s sur le Parquet non partitionné. Le run 1 Worker a montré un filtre partitionné à 0,429 s, résultat influencé par le cache OS/JVM et l’ordre des actions ; il ne faut pas en conclure qu’un Worker est intrinsèquement meilleur. Un protocole académique renforcé randomiserait l’ordre, ferait un warm-up et au moins cinq répétitions.

## Durées du pipeline 1M issues des manifestes

| Étape | Durée réelle (s) | Lignes |
|---|---:|---:|
| génération chunked | 30,710 | 1 000 000 écrites |
| validation locale | 20,478 | 1 000 000 lues ; 19 129 invalides |
| ingestion HDFS Raw | 21,866 | 1 000 000 |
| Bronze | 31,722 | 1 000 000 |
| Silver | 97,940 | 980 872 valides ; 19 128 rejetées |
| Gold | 38,742 | 18 241 lignes agrégées |
| validation Silver | 24,346 | invariant de conservation réussi |
| validation Gold | 16,726 | recalculs réussis |
| fichier Spark SQL principal | 18,314 | 11 instructions mesurées |

Le validateur local et Spark divergent d’une ligne sur la classification invalide (19 129 contre 19 128) car le dédoublonnage distribué choisit une occurrence canonique ; l’invariant Spark réellement attendu est exact : `980 872 + 19 128 = 1 000 000`.

## Reproduction

Avec deux Workers actifs :

```powershell
docker compose --profile tools run --rm spark-submit "/opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.cores.max=4 /opt/project/benchmarks/run_benchmarks.py --csv-input hdfs://namenode:9000/data/raw/measurements/batch_id=benchmark-1m --parquet-input hdfs://namenode:9000/data/bronze/measurements/batch_id=benchmark-1m --dataset-rows 1000000 --worker-count 2 --spark-partitions 8 --unpartitioned-output hdfs://namenode:9000/benchmarks/1m/unpartitioned-worker2 --results /opt/project/benchmarks/results/benchmark_results.csv"
.\.venv\Scripts\python.exe benchmarks\create_charts.py
```

Pour un Worker : `docker compose stop spark-worker-2`, vérifier qu’un seul Worker est `ALIVE` via <http://localhost:8080/json>, exécuter avec `--worker-count 1`, puis `docker compose start spark-worker-2`. Ne jamais laisser le Worker arrêté après le test.

