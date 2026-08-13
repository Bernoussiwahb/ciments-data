# Benchmarks : protocole et résultats factuels

## Règle de preuve

Une ligne `SUCCESS` de `benchmarks/results/benchmark_results.csv` est écrite seulement après l’action Spark. Le graphique `benchmarks/charts/benchmark_duration.svg` est généré uniquement depuis ces lignes. Aucune durée n’est extrapolée. Les volumes absents sont `NOT_EXECUTED`.

## Environnement de mesure

- Date : 2026-08-13 ; hôte Windows/WSL2, Intel Core i7-9750H, 12 processeurs logiques, 15,84 Gio de RAM.
- Spark 3.5.8, exécuteurs 1 cœur / 1 Gio, `spark.sql.shuffle.partitions=8`.
- HDFS 3.4.2 avec deux DataNodes et réplication 2.
- Datasets synthétiques : 90 équipements, 3 sites, fréquence une minute, 2 % d’injections invalides ; seeds 2026/2027/2028 pour 1M/5M/10M.
- Fichiers CSV : 8 à 1M, 16 à 5M et 32 à 10M ; chunk de 50 000 lignes.

Les mesures incluent la planification, les E/S HDFS et l’action, avec un cluster déjà démarré. Elles ne constituent pas un benchmark matériel universel. Un seul passage par scénario a été réalisé : les conclusions sont indicatives, sans intervalle de confiance.

## Matrice d’exécution

| Volume | Génération/Batch | CSV vs Parquet | 1 vs 2 Workers | partitionné vs non partitionné | Statut |
|---:|---|---|---|---|---|
| 10 000 | Oui, validation fonctionnelle | Non ciblé | Non ciblé | Non ciblé | `VALIDATED` fonctionnel |
| 1 000 000 | Oui, bout en bout | Oui | Oui | Oui | `SUCCESS` |
| 5 000 000 | Génération + Raw + Bronze | Oui | 2 Workers seulement | Oui | `SUCCESS` partiel Batch |
| 10 000 000 | Génération + Raw + Bronze | Oui | 2 Workers seulement | Oui | `SUCCESS` partiel Batch |
| 20 000 000 | Non, conditionnel à la machine | Non | Non | Non | `NOT_EXECUTED` |

Les volumes 5M et 10M sont réellement testés jusqu’à Bronze et dans les comparaisons de lecture/écriture. Silver, Gold et SQL à ces deux volumes n’ont pas été exécutés et ne sont pas présentés comme tels. Le 20M reste `NOT_EXECUTED`, car la RAM réelle auditée est environ deux fois inférieure aux 32 Gio annoncés et 10M suffit à démontrer la montée en volume sans mettre inutilement l’hôte sous pression.

## Montée en volume réelle — deux Workers

| Volume | Génération (s) | HDFS Raw (s) | Bronze (s) | CSV scan (s) | Parquet scan (s) | CSV (Mio) | Parquet (Mio) |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1M | 30,710 | 21,866 | 31,722 | 5,580 | 1,214 | 208,794 | 80,021 |
| 5M | 152,089 | 94,270 | 101,494 | 11,305 | 2,885 | 1 044,388 | 399,469 |
| 10M | 313,044 | 177,086 | 161,533 | 13,847 | 3,103 | 2 088,119 | 797,336 |

Les temps de génération croissent presque proportionnellement : 32 562, 32 876 et 31 944 lignes/s. HDFS inclut la copie conservant les octets, le comptage des lignes et la vérification SHA-256 des sources et destinations. Bronze produit Parquet Snappy partitionné sans modifier les ressources Spark. Les scans 5M/10M bénéficient probablement du cache HDFS/OS et d’un nombre de fichiers plus favorable ; le débit superlinéaire observé ne doit donc pas être présenté comme une loi de scalabilité.

**Observation mémoire :** chaque exécuteur est resté limité à 1 Gio, avec un `MemoryStore` Spark d’environ 434,4 Mio observé dans les logs, sur deux Workers de 1,5 Gio. Aucun Worker n’a redémarré et aucun échec mémoire n’est apparu pendant 10M. Ce constat prouve que le run tient dans le budget configuré ; ce n’est pas une mesure fine du pic RSS de Docker ou de Windows.

Pour 5M, le scan Parquet est 3,92 fois plus rapide que CSV et occupe 38,25 % de sa taille. Pour 10M, il est 4,46 fois plus rapide et occupe 38,18 % de la taille CSV. Les seeds diffèrent entre volumes afin d’avoir des runs reproductibles distincts, mais les mêmes profils et paramètres structurels sont conservés.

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

Sur les runs 5M/10M, le jour sélectionné automatiquement était le 30 : 0,360 s contre 1,219 s à 5M, puis 0,405 s contre 1,551 s à 10M pour partitionné contre non partitionné. Ce résultat est cohérent avec le partition pruning, mais reste lui aussi un passage unique.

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

Cette dernière commande produit `benchmark_duration.svg` et `benchmark_throughput.svg`, tous deux exclusivement depuis les lignes `SUCCESS` du CSV suivi par Git.

Pour un Worker : `docker compose stop spark-worker-2`, vérifier qu’un seul Worker est `ALIVE` via <http://localhost:8080/json>, exécuter avec `--worker-count 1`, puis `docker compose start spark-worker-2`. Ne jamais laisser le Worker arrêté après le test.
