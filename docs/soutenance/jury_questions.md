# Questions probables du jury

**Pourquoi ce projet est-il Big Data ?**  Il met en œuvre stockage distribué HDFS, calcul parallèle Spark, flux Kafka, traitement stateful en temps événement, qualité et mesures de scalabilité. Le volume 1M seul n’est pas l’argument principal ; l’architecture et ses propriétés le sont.

**Pourquoi Hadoop/HDFS ?**  Pour démontrer blocs, réplication, namespace et stockage réparti. Un disque local serait plus simple mais ne montrerait pas ces propriétés.

**Pourquoi deux DataNodes ?**  Pour observer la réplication 2 et la localisation de blocs. Ils restent sur le même PC : ce n’est pas une vraie tolérance à la panne physique.

**Pourquoi Spark ? Pourquoi pas Pandas ?**  Spark répartit les partitions et exécute un plan paresseux sur plusieurs Workers. Pandas travaille principalement dans la mémoire d’un processus et ne démontre pas le calcul distribué visé.

**Transformation vs action ?**  Une transformation construit un nouveau DataFrame sans exécuter immédiatement (`filter`, `select`). Une action déclenche le plan (`count`, `first`, `write`).

**Qu’est-ce que la lazy evaluation ?**  Spark retarde l’exécution afin d’optimiser le plan global, pousser filtres/projections et fusionner des étapes.

**Partition Spark ?**  Un sous-ensemble logique traité par une tâche. Trop peu limite le parallélisme ; trop crée de l’ordonnancement et de petits fichiers.

**Shuffle ?**  Redistribution réseau/disque des données entre partitions, typique de `groupBy`, `join` ou `repartition`; il est plus coûteux qu’une transformation narrow.

**Pourquoi Parquet ?**  Format colonne compressé : lecture sélective, predicate pushdown, types et taille réduite. Le run 1M mesuré l’a montré plus rapide et plus compact que CSV.

**Pourquoi Kafka / un broker ?**  Kafka découple producteurs et consommateurs, conserve un journal ordonné par partition et absorbe les différences de rythme. Un broker local suffit à la démonstration, pas à la haute disponibilité.

**Topic, partition, consumer group ?**  Le topic est le flux nommé ; une partition est un journal ordonné ; un consumer group partage les partitions entre consommateurs et suit leurs offsets.

**Batch vs streaming ?**  Batch traite un ensemble borné ; streaming traite un flux non borné par micro-batches avec état, offsets et checkpoints.

**Event time vs processing time ?**  Event time vient de la source et décrit quand l’événement s’est produit ; processing time décrit quand Spark l’a traité. Les retards rendent leur distinction nécessaire.

**Watermark ?**  Une borne sur le retard accepté. Spark peut fermer/évacuer l’état des fenêtres plus anciennes, évitant une croissance infinie.

**Checkpoint ?**  Stockage durable des offsets, commits et état streaming. Il permet une reprise cohérente après arrêt.

**Bronze/Silver/Gold ?**  Bronze conserve source + provenance ; Silver contient les données typées valides ; Gold contient les agrégats prêts à consommer. Raw garde les fichiers originaux et Quarantaine les rejets.

**Pourquoi une quarantaine ?**  Pour ne ni perdre ni mélanger les données incorrectes ; chaque rejet reste auditable et peut être corrigé.

**Comment savez-vous que Silver est correcte ?**  Règles déterministes indépendantes de l’étiquette d’injection, absence de doublons résiduels, schéma contrôlé et invariant `Silver + Quarantaine = Bronze` validé par un programme séparé.

**Comment calculez-vous la consommation spécifique ?**  `SUM(energy) / SUM(production)` ; la moyenne simple de ratios donnerait le même poids à de petits et grands volumes.

**Comment calculez-vous la disponibilité ?**  `RUNNING / (RUNNING + STOPPED + IDLE)`. La maintenance planifiée est exclue du temps requis ; IDLE reste inclus comme temps disponible mais non productif.

**Le cluster est-il réellement distribué ?**  Les processus et données sont distribués entre conteneurs et les tâches s’exécutent sur deux Workers. Physiquement, tout est sur un PC ; la résilience et le réseau ne sont donc pas ceux d’un cluster multi-hôtes.

**Comment mesurez-vous la scalabilité ?**  Même dataset et action avec un puis deux Workers, ainsi que CSV/Parquet et partitionné/non partitionné. Un passage a été fait ; il faudrait plusieurs répétitions et hôtes pour une étude robuste.

**Pourquoi pas Hive ?**  Spark SQL et des tables externes recréées suffisent. Un métastore supplémentaire consommerait des ressources sans exigence de partage de catalogue.

**Pourquoi pas un Lakehouse ?**  Il n’y a pas de besoin ACID, time travel ou mises à jour concurrentes. HDFS + Parquet + médaillon est correctement appelé Data Lake.

**Pourquoi pas de Machine Learning ?**  La problématique porte sur ingestion, distribution, qualité, streaming et analyse. Ajouter un modèle aurait dilué les preuves du cœur Big Data et ne répondait pas au périmètre.

**Les données viennent-elles de Ciments du Maroc ?**  Non. Elles sont entièrement synthétiques, inspirées d’un vocabulaire cimentier, sans donnée interne ou officielle.

**Principales limites ?**  Un PC, un NameNode, un broker, absence de sécurité d’entreprise et de métastore, benchmark à passage unique, données synthétiques, Silver/Gold non exécutés à 5M/10M et volume 20M non exécuté.
