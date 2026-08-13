# Cadrage du projet

## Identité

- Étudiant : Wahb Bernousi — EMSI, année universitaire 2025-2026.
- Encadrante académique : Ghezlane Halhoul Merabet.
- Encadrant de stage : Hamza Benhadou.
- Organisme d’accueil : Ciments du Maroc.
- Durée indicative : deux mois ; exécution entièrement locale sous Windows 11, Docker Desktop et WSL2.

## Problématique

**Comment concevoir, sur une infrastructure locale conteneurisée, une plateforme Big Data fiable, reproductible et évolutive permettant d’ingérer des données industrielles synthétiques en mode batch et en temps réel, de les stocker dans un système distribué, de les transformer avec Apache Spark, d’en contrôler la qualité et de produire des indicateurs analytiques mesurables ?**

## Périmètre

Le livrable est un prototype démontrable de Data Lake industriel. Il couvre la génération synthétique chunked, l’ingestion Raw dans HDFS, les transformations Spark Bronze/Silver/Quarantaine/Gold, Spark SQL, Kafka et Structured Streaming, les contrôles qualité, l’observabilité par manifestes, les benchmarks et un dashboard.

Sont explicitement hors périmètre : données internes de l’entreprise, production industrielle, cluster physique multi-serveurs, sécurité d’entreprise, haute disponibilité complète, réplication Kafka multi-brokers, Hive, format de table transactionnel, Machine Learning et intelligence artificielle.

## Critères de réussite

Une capacité n’est marquée `VALIDATED` qu’avec une commande exécutée, un code retour, une sortie ou un manifeste vérifiable. Les invariants prioritaires sont : deux DataNodes vivants avec réplication HDFS 2 ; deux Spark Workers ; accès Spark à HDFS ; conservation Raw = Bronze ; conservation Bronze = Silver + Quarantaine ; agrégats Gold recalculés ; checkpoints, event time, watermark et fenêtres streaming ; benchmark sans valeur fabriquée.

## Hypothèses et honnêteté

Les neuf types d’équipements et leurs plages sont des hypothèses pédagogiques centralisées dans `config/equipment_ranges.yml`. Une valeur inhabituelle mais valide reste un événement métier ; seules les violations déterministes des règles documentées deviennent des erreurs de données. Les résultats ne sont ni officiels ni représentatifs de la performance réelle d’une cimenterie.

## Risques et réponses

| Risque | Réponse |
|---|---|
| RAM réelle inférieure aux 32 Gio annoncés | Budget recalé sur 15,84 Gio ; fichiers chunked ; exécuteurs de 1 Gio |
| Services sur un seul PC | Présenter la distribution logique sans revendiquer une tolérance aux pannes physique |
| Volumes longs à exécuter | Statuts `NOT_EXECUTED` explicites ; aucune extrapolation présentée comme mesure |
| Perte de l’environnement Docker pendant la soutenance | Manifestes, résultats et exports réels conservés ; scénario Batch de secours |
| Confusion Data Lake/Lakehouse | Terminologie Data Lake + médaillon ; aucune ACID revendiquée |

