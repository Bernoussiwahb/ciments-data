# Audit initial — 13 août 2026

## Statut

`VALIDATED` pour l'audit en lecture seule. Les constats ci-dessous proviennent de commandes réellement exécutées.

## Localisation et Git

- `C:\ciments_big_data` était absent au début de l'audit.
- Le dépôt trouvé était `C:\ciments_lakehouse`, branche `main`, alignée sur `origin/main`.
- Dernier commit observé : `8b7d7e444c7b9ed0579529849e1cabea4d2de15c`, « Ajout de l'entraînement et de la validation Isolation Forest ».
- Deux rapports HTML/PDF non suivis et plusieurs répertoires ignorés existaient dans le dépôt historique. Ils n'ont pas été copiés ni modifiés.
- Une copie Git de travail a été créée dans `C:\Users\HP\Documents\ciments` et exposée par jonction sous `C:\ciments_big_data`.

## État fonctionnel trouvé

Le dépôt versionné contenait 23 fichiers suivis : génération synthétique locale, transformations et validations Pandas/PyArrow, dictionnaire et référentiel de quatre équipements. Il ne contenait ni README, ni Compose, ni HDFS, ni Spark distribué, ni Kafka, ni streaming, ni tests automatisés, ni benchmark, ni dashboard.

Les composants suivants contrevenaient au nouveau périmètre sans IA :

- entraînement et validation Isolation Forest ;
- préparation de variables destinée au modèle ;
- dépendances `scikit-learn` et `joblib` ;
- répertoire local `models/` et rapports mentionnant des métriques de modèle.

Les fichiers IA versionnés ont été retirés de la copie de travail. Les artefacts ignorés du dépôt historique restent intacts.

## Machine observée

| Élément | Observation réelle |
|---|---|
| OS | Windows NT 10.0.26200.0, 64 bits |
| CPU | Intel Core i7-9750H, 12 processeurs logiques |
| RAM | 15,84 Go installés, 5,49 Go disponibles lors de la mesure |
| Disque C: | 930,50 Go, 817,82 Go libres |
| Python hôte | 3.12.10 |
| Java hôte | Microsoft OpenJDK 17.0.19 LTS |
| Docker CLI | 29.6.1 |
| Docker Compose | 5.2.0 |
| WSL | 2.7.10.0, distribution `docker-desktop` en WSL2 |
| Docker daemon | arrêté pendant l'audit |

La RAM réelle est sensiblement inférieure aux « environ 32 Go » annoncés. Les limites Compose sont donc définies pour rester proches de 8 Go au total et devront être ajustées après observation.

## Commandes de preuve principales

```powershell
git -C C:\ciments_lakehouse status --short --branch
git -C C:\ciments_lakehouse log -1
git -C C:\ciments_lakehouse ls-files
docker --version
docker compose version
docker info
wsl --version
wsl --status
wsl --list --verbose
python --version
java -version
```

`docker info` et `docker ps` ont échoué car le moteur Docker Desktop était arrêté. Aucune validation de conteneur n'est donc revendiquée à ce stade.

## Décisions initiales

1. Requalifier le projet en **Data Lake industriel avec architecture médaillon**, pas en Lakehouse transactionnel.
2. Remplacer progressivement les traitements Pandas/PyArrow par PySpark distribué.
3. Utiliser deux DataNodes et deux Spark Workers conteneurisés sur un seul PC, sans les présenter comme quatre machines physiques.
4. Choisir Streamlit uniquement comme restitution des exports Gold, le traitement restant dans Spark.
5. Conserver des statuts explicites `NOT_EXECUTED` tant que Docker et les benchmarks n'ont pas été réellement exécutés.
