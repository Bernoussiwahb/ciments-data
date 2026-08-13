# Plan de secours pour la soutenance

## Niveau 0 — vérification 30 minutes avant

```powershell
docker compose ps
Invoke-RestMethod http://localhost:8501/_stcore/health
(Invoke-RestMethod http://localhost:8080/json).workers | Select-Object id,state
docker compose exec namenode hdfs dfsadmin -report
```

Conserver localement les manifestes réels, `benchmark_results.csv`, `benchmark_duration.svg` et les exports `data/dashboard`. Les captures éventuellement utilisées doivent être prises depuis cette exécution, jamais fabriquées.

## Kafka indisponible

Montrer le code producteur/consumer, les checkpoints HDFS, le manifeste et la validation du run réel de 80 messages/62 agrégats. Faire la démonstration Batch et le dashboard. Dire explicitement « le service Kafka de la démo est indisponible ; voici la preuve de l’exécution antérieure ».

## Spark streaming indisponible

Vérifier que Batch fonctionne. Montrer l’architecture event time/watermark/checkpoint et les fichiers Gold streaming déjà exportés. Ne pas prétendre à un flux live.

## Docker Desktop indisponible

Tenter uniquement un redémarrage normal de Docker Desktop, sans supprimer les volumes. Utiliser ensuite le rapport, les diagrammes, manifestes et résultats enregistrés. Le générateur et ses tests unitaires restent démontrables avec `.venv`.

## HDFS indisponible

Ne pas formater le NameNode devant le jury. Montrer `docker compose logs namenode datanode-1 datanode-2`, expliquer le rôle des volumes et basculer sur les preuves enregistrées.

## Dashboard indisponible

Vérifier `docker compose --profile dashboard logs dashboard`. Présenter les CSV Gold exportés et les graphiques du rapport. Le dashboard est une restitution, pas le cœur du pipeline.

## Temps insuffisant

Priorité : architecture → deux nœuds/workers → invariant qualité → une requête SQL → une preuve streaming → benchmark réel. Ne pas relancer 1M. Une démo courte honnête vaut mieux qu’une longue commande non terminée.

