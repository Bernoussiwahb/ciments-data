# Journal d’avancement et preuves

Les statuts ci-dessous reposent sur des commandes réellement exécutées le 13 août 2026. Les données sont exclusivement synthétiques et les volumes non testés ne sont pas extrapolés.

## Phase 0 — Audit — `VALIDATED`

- **Travail :** inventaire Git et fichiers, lecture du dépôt, détection du périmètre historique IA/Pandas, audit OS/CPU/RAM/disque/Python/Java/Docker/WSL.
- **Constats :** dépôt demandé absent puis exposé par jonction vers la copie de travail ; RAM réelle 15,84 Gio, pas 32 ; Docker daemon initialement arrêté ; dernier commit historique centré Isolation Forest.
- **Corrections :** retrait documenté des modèles, préparation de variables, dépendances et validateurs IA ; conservation du dépôt historique intact ; terminologie Data Lake médaillon.
- **Preuves :** `git status`, `git log -1`, `git ls-files`, `docker --version`, `docker info`, `wsl --status`, `python --version`, `java -version`.

## Phase 1 — Environnement — `VALIDATED`

- **Stack :** Hadoop 3.4.2/Java 11 ; Spark-PySpark 3.5.8/Scala 2.12/Java 17 ; Kafka 3.9.2 KRaft ; Python 3.12.10.
- **Services :** 1 NameNode, 2 DataNodes, 1 Spark Master, 2 Workers et 1 broker Kafka, tous sains lors du contrôle final.
- **Preuves HDFS :** deux DataNodes `Live`; sur le lot d’intégration, `fsck` retourne `HEALTHY`, quatre blocs, deux DataNodes et réplication moyenne 2,0.
- **Preuves Spark :** Master voit deux Workers `ALIVE`; smoke Spark→HDFS : 1 000 lignes, somme ID 499 500, quatre partitions, exécuteurs sur les deux Workers.
- **Preuve Kafka :** topic à trois partitions créé et événements consommés par Structured Streaming.
- **Erreurs/corrections :** configuration HDFS initiale corrigée ; budget Compose réduit à environ 8 Gio ; connecteur Kafka lancé avec Ivy `/tmp/.ivy2`.

## Phase 2 — Modèle de données — `VALIDATED`

- **Travail :** neuf profils d’équipements, transitions d’état, schéma canonique de 20 champs, dictionnaire complet, règles métier/qualité centralisées.
- **Contrôles :** production nulle hors RUNNING ; énergie = puissance × durée ; énergie spécifique conditionnelle ; tolérance 2 % ; plages physiques propres au type.
- **Honnêteté :** les plages sont pédagogiques et synthétiques ; événements inhabituels et erreurs de donnée sont distingués.

## Phase 3 — Génération — `VALIDATED`

- **10k :** 10 000 lignes, 2 183 197 octets, génération 0,382 s ; validation 9 789 valides, 211 invalides, 26 doublons.
- **1M :** 1 000 000 lignes, huit CSV, 218 936 190 octets, génération chunked 30,710 s ; validation 20,478 s, 980 871 valides, 19 129 invalides, 2 435 doublons.
- **Paramètres 1M :** seed 2026, 90 équipements, trois sites, janvier 2026, fréquence une minute, invalid-rate 2 %.
- **Test reproductibilité :** couvert par les tests unitaires avec seed fixe.

## Phase 4 — Pipeline Batch — `VALIDATED`

- **1M Raw :** ingestion HDFS 21,866 s, huit fichiers, nombre et octets exacts.
- **Bronze :** 1 000 000 lignes Parquet, huit partitions Spark, 31,722 s.
- **Silver/Quarantaine :** 980 872 valides + 19 128 rejets = 1 000 000 ; 97,940 s ; validateur indépendant `SUCCESS` en 24,346 s.
- **Gold :** tables horaires 16 740, équipement/jour 720, site/jour 24, qualité 9, alarmes 720 et performance pipeline 28 lors du run 1M ; construction 38,742 s ; validation indépendante 16,726 s.
- **Smoke automatisé final :** `run_pipeline_smoke.ps1 -Rows 500`, exit code 0, 173,7 s ; 500 Bronze, 483 Silver, 17 Quarantaine, Gold et SQL `SUCCESS`.
- **Écart expliqué :** le validateur local classe une ligne de plus invalide que Spark sur 1M à cause de l’arbitrage du doublon ; la conservation distribuée reste exacte.

## Phase 5 — Spark SQL — `VALIDATED`

- **Travail :** tables externes, réparation des partitions et dix KPI/qualité ; option `explain()`.
- **Résultat 1M :** fichier principal, onze instructions mesurées, 18,314 s, manifeste `36f7cc158fc54773beee98e949943a30`.
- **Erreur/correction :** premières tables vides car partitions non découvertes ; ajout de `MSCK REPAIR TABLE`. Aucun résultat SQL n’est codé en dur.

## Phase 6 — Streaming — `VALIDATED`

- **Premier essai :** 80 messages, événements tardifs, deux Workers, checkpoints HDFS, watermark observé, 80 Bronze et 62 agrégats ; validation `SUCCESS`.
- **Relance finale après correction métriques :** 40 messages envoyés en 2,001 s ; huit micro-batches Bronze, neuf métriques, manifeste `rows_read=40`, watermark `2026-08-13T15:57:43.770Z` ; validation 40 Bronze / 28 agrégats, tous les checks réussis.
- **Correction :** le manifeste additionne désormais les entrées de `recentProgress` au lieu de lire seulement le dernier micro-batch inactif.
- **Nettoyage :** conteneur de test terminé supprimé ; checkpoints et résultats de preuve conservés dans HDFS.

## Phase 7 — Tests — `VALIDATED`

- **Unitaires :** compilation Python réussie ; `9 passed in 0.16s` avec générateur, énergie, ratio, états, identifiants, seed, règles et manifestes.
- **Intégration :** smoke Spark/HDFS, pipeline 500 lignes bout en bout, validateurs 10k/1M, Spark SQL et deux validations Kafka→Structured Streaming.
- **Configuration :** `docker compose --profile dashboard config --quiet`, exit code 0.
- **Régression périmètre :** recherche des termes/modèles IA dans le code actif : aucun résultat.

## Phase 8 — Benchmarks — `VALIDATED_1M_5M_10M`

- **1M, 2 Workers :** CSV scan 5,580 s ; Parquet 1,214 s ; écriture Parquet non partitionnée 14,524 s.
- **1M, 1 Worker :** CSV 7,561 s ; Parquet 1,664 s ; écriture 23,903 s.
- **Taille :** CSV 208,794 Mio ; Parquet partitionné 80,021 Mio.
- **Partition :** filtre 2 Workers 0,889 s partitionné contre 1,090 s non partitionné ; réserve de cache/ordre documentée.
- **5M, 2 Workers :** génération 152,089 s ; HDFS 94,270 s ; Bronze 101,494 s ; CSV scan 11,305 s ; Parquet 2,885 s ; 1 044,388 Mio contre 399,469 Mio ; filtre partitionné/non partitionné 0,360/1,219 s.
- **10M, 2 Workers :** génération 313,044 s ; HDFS 177,086 s ; Bronze 161,533 s ; CSV scan 13,847 s ; Parquet 3,103 s ; 2 088,119 Mio contre 797,336 Mio ; filtre partitionné/non partitionné 0,405/1,551 s.
- **Périmètre 5M/10M :** génération, Raw, Bronze et benchmark exécutés ; Silver/Gold/SQL `NOT_EXECUTED` à ces volumes.
- **Graphiques :** durée et débit SVG générés exclusivement depuis les 29 lignes `SUCCESS` du CSV de résultats : 20 actions Spark + 9 étapes issues des manifestes.
- **20M :** `NOT_EXECUTED`; aucune durée, taille ou courbe fabriquée.

## Phase 9 — Dashboard — `VALIDATED`

- **Travail :** export compact des Gold HDFS et application Streamlit avec filtres et onglets KPI/qualité/streaming/performance.
- **Export réel :** 1 597 lignes au total ; aplatissement de la fenêtre streaming pour CSV.
- **Preuves :** conteneur `healthy`, endpoint `/_stcore/health = ok`, page HTTP 200 et 10 626 octets.
- **Erreur/correction :** le premier export refusait la colonne structurée `window`; ajout de `window_start`/`window_end`.

## Phase 10 — Documentation — `VALIDATED`

- README, cadrage, six diagrammes Mermaid, versions, architecture, budget, dictionnaire, règles qualité, installation PowerShell, runbook, benchmarks et journal créés.
- Décisions Hive/Lakehouse et comparaison Streamlit/Superset/Power BI justifiées.
- Commandes hôte en PowerShell ; commandes Linux explicitement encapsulées par Docker.

## Phase 11 — Rapport et soutenance — `VALIDATED`

- Trame technique de 30 sections, plan de 15 slides, speech chronométré, démo 7–9 minutes, questions/réponses jury et plan de secours.
- Les chiffres repris viennent des manifestes/résultats réels ; le périmètre partiel 5M/10M et le 20M non exécuté sont explicitement documentés.

## Extension — Notifications événementielles — `VALIDATED`

- **Architecture :** Spark détecte trois règles configurables et publie dans `industrial-alerts`; un service Python indépendant consomme, déduplique, persiste dans SQLite et livre les e-mails à Mailpit.
- **Cycle de vie :** incidents `OPEN`, `ACKNOWLEDGED` et `RESOLVED`; rejeu exact idempotent, cooldown de 600 secondes, renvoi en cas d’escalade WARNING vers CRITICAL et dead-letter topic en cas d’échec.
- **Frontend :** cinquième onglet Streamlit avec compteurs, filtres, historique, acquittement et résolution; boîte SMTP locale sur le port 8025.
- **Validation du 8 septembre 2026 :** premier essai avec 300 mesures et 18 incidents issus des seuils Spark; essai final après correction des métriques avec 40 mesures, `rows_read=40`, huit événements d’alerte publiés et statut `SUCCESS`. Les e-mails sont capturés par Mailpit et l’API d’acquittement/résolution est validée.
- **Tests :** tests unitaires de seuils, idempotence, cooldown, escalade et cycle de vie; test Streamlit sans exception avec cinq onglets.
- **Limite :** les seuils et destinataires restent synthétiques; Mailpit ne transmet aucun e-mail externe et l’API locale n’implémente pas d’authentification.

## État final et prochaine étape recommandée

Le socle demandé est exécutable et démontré à 10k/1M, Batch et streaming. La montée en volume 5M/10M est prouvée jusqu’à Bronze et dans les comparaisons Spark ; le 20M reste conditionnel et non exécuté. Avant la soutenance : refaire une répétition chronométrée de la démo, prendre des captures réelles des UI et, si une machine disposant réellement de 32 Gio est disponible, répéter les benchmarks et exécuter Silver/Gold sur 5M/10M.
