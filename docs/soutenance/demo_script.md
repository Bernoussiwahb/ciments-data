# Démonstration réelle — 7 à 9 minutes

## Préparation avant le jury

1. Démarrer Docker Desktop puis les services.
2. Exécuter un lot `demo-jury` de 10 000 lignes et conserver ses manifestes.
3. Exporter Gold puis démarrer le dashboard.
4. Ouvrir à l’avance : NameNode 9870, Spark Master 8080, dashboard 8501 et un terminal PowerShell.
5. Vérifier `docker compose ps` et ne supprimer aucun volume/checkpoint.

## Déroulé

**0:00–0:45 — Infrastructure**

```powershell
docker compose ps
docker compose exec namenode hdfs dfsadmin -report
(Invoke-RestMethod http://localhost:8080/json).workers | Select-Object id,state,cores,memory
```

Montrer deux DataNodes et deux Workers, puis rappeler qu’ils sont conteneurisés sur un PC.

**0:45–1:30 — Génération**

Générer 2 000 lignes dans un répertoire neuf avec la commande du runbook ; ouvrir le manifeste et un extrait CSV. Montrer le nombre de fichiers et la seed.

**1:30–3:30 — Batch**

Pour éviter les temps morts, utiliser le lot `demo-jury` préchargé. Lister Raw dans HDFS, montrer le manifeste Bronze, le compte Silver/Quarantaine et le validateur Gold. Ne relancer une étape que si elle tient dans le temps imparti.

**3:30–4:30 — SQL**

Exécuter `run_spark_sql.py` avec `kpi_queries.sql`, limité à quelques lignes. Montrer le résultat et la durée dans le manifeste.

**4:30–6:00 — Streaming**

Démarrer le consommateur avec un nouveau `$StreamId`, puis envoyer 30 à 50 événements. Montrer les offsets Kafka et les répertoires checkpoint/Gold. Si l’agrégat attend le watermark, expliquer l’attente et montrer le résultat réel du run validé précédent.

**6:00–7:00 — Dashboard**

Filtrer une date et un site ; montrer qualité, production/énergie, performance pipeline et métriques streaming.

**7:00–8:00 — Benchmark**

Ouvrir `benchmark_duration.svg` et le CSV source. Citer uniquement 1M et les limites méthodologiques.

## Règles de démonstration

- Ne pas relancer 1M devant le jury.
- Ne pas utiliser `--overwrite` sur un lot de preuve sans raison.
- Ne pas annoncer une fenêtre encore non matérialisée comme réussie.
- Si une commande échoue, lire le message puis basculer vers le plan de secours ; ne jamais improviser un résultat.

