# Trame technique du rapport de stage

> Document de travail pour Wahb Bernousi — EMSI 2025-2026. Toutes les données décrites sont synthétiques. Le prototype n’utilise aucune donnée interne de Ciments du Maroc, ne fonctionne pas en production et n’emploie ni Machine Learning ni intelligence artificielle.

## 1. Introduction

L’industrie génère des mesures fréquentes issues d’équipements hétérogènes. Le volume, la vélocité et la variété de ces données rendent utile une architecture capable de séparer acquisition, stockage, qualité et restitution. Ce stage propose un prototype local reproductible qui démontre ces mécanismes avec des composants standards du Big Data.

## 2. Présentation de l’organisme

Présenter Ciments du Maroc à partir de sources publiques et validées par l’étudiant : activités, implantation générale et contexte industriel. Ne pas attribuer au prototype un usage interne et ne pas décrire d’architecture confidentielle. **[À compléter par l’étudiant avec les informations institutionnelles autorisées et leurs sources.]**

## 3. Contexte

L’étudiant ne dispose pas de données industrielles internes. Le travail adopte donc un générateur synthétique transparent, paramétrable et seedé. Le PC local sous Windows 11 héberge Docker Desktop/WSL2 ; tous les nœuds sont des conteneurs sur une même machine.

## 4. Problématique

Comment concevoir, sur une infrastructure locale conteneurisée, une plateforme Big Data fiable, reproductible et évolutive permettant d’ingérer des données industrielles synthétiques en mode batch et en temps réel, de les stocker dans un système distribué, de les transformer avec Apache Spark, d’en contrôler la qualité et de produire des indicateurs analytiques mesurables ?

## 5. Objectifs

Les objectifs opérationnels sont : générer progressivement plusieurs millions de mesures ; ingérer batch et streaming ; stocker sur HDFS répliqué ; distribuer les transformations ; isoler les données incorrectes ; produire des KPI auditables ; observer latence et débit ; comparer formats et ressources ; restituer les résultats dans un dashboard simple.

## 6. Big Data

Le volume est démontré par le million de lignes réellement exécuté et par un générateur conçu pour des volumes plus grands. La vélocité est illustrée par Kafka et Structured Streaming. La variété apparaît dans les fichiers CSV/JSONL, les messages JSON et les types métier. La véracité est traitée par les règles qualité et la quarantaine. La valeur prend la forme de KPI de production, énergie, disponibilité et alarmes. Le projet ne prétend pas que 1M nécessite intrinsèquement Hadoop ; il démontre une architecture et des propriétés qui deviennent pertinentes à plus grande échelle.

## 7. Architecture distribuée

Docker Compose orchestre un NameNode, deux DataNodes, un Spark Master, deux Workers, Kafka et un dashboard optionnel. La séparation des processus permet d’observer distribution et parallélisme. Cependant, le disque, le réseau physique et l’alimentation restent ceux d’un seul PC : la topologie n’offre pas la résilience d’un cluster multi-serveurs.

## 8. Hadoop

Hadoop fournit ici HDFS et ses outils d’administration. YARN n’est pas utilisé : Spark fonctionne en mode Standalone, plus simple pour un prototype local. Ce choix réduit les services et la mémoire tout en conservant la démonstration de stockage distribué.

## 9. HDFS

Le NameNode gère le namespace et la localisation des blocs. Deux DataNodes stockent les blocs dans des volumes Docker distincts ; la réplication est fixée à 2. Les commandes `hdfs dfsadmin -report` et `hdfs fsck ... -blocks -locations` vérifient respectivement les nœuds vivants et les répliques. Le Raw est copié sans transformation et identifié par `batch_id`.

## 10. Spark

Spark 3.5.8 traite les données via des DataFrames et des fonctions natives. Les transformations restent paresseuses jusqu’à une action. Les agrégations et repartitionnements provoquent des shuffles, tandis que les projections/filtres sont généralement étroits. Le projet limite le driver à 1 Gio, utilise quatre cœurs au total et évite `collect()`, `toPandas()` et les UDF Python sur les grands volumes. Les plans `explain()` permettent d’observer les scans, échanges et filtres.

## 11. Kafka

Kafka 3.9.2 fonctionne en KRaft, ce qui retire ZooKeeper. Le topic `industrial-measurements` possède trois partitions. Le broker unique est suffisant pour le flux de démonstration mais impose une réplication 1 et ne fournit pas de haute disponibilité. La clé `equipment_id` garde en principe les événements d’un équipement dans la même partition.

## 12. Données synthétiques

Le générateur simule neuf types d’équipement. Les plages propres à chaque type sont configurées en YAML. Les états suivent une chaîne de transitions, et la charge relie production, puissance, courant et capteurs. Pour un intervalle d’une minute, `energy = power / 60`, `production = rate / 60` et `specific energy = energy / production` si la production est positive. Hors RUNNING, la production est nulle. Un taux contrôlé injecte doublons, nulls, valeurs négatives, identifiants, timestamps, états, formules ou plages invalides. La génération est chunked et déterministe avec la même seed.

## 13. Architecture du projet

Le dépôt sépare `simulation`, `src/common`, pipelines par couche, SQL, configuration, infrastructure, tests, benchmarks, dashboard et documentation. Les chemins HDFS et paramètres sont centralisés. Chaque programme possède une CLI `argparse` et produit un manifeste JSON avec run ID, durée, volumes, partitions, paramètres et statut.

## 14. Pipeline Batch

Le parcours est : génération locale → Raw HDFS → Bronze Parquet → Silver/Quarantaine → Gold. Chaque écriture de lot est isolée par `batch_id`. Le mode `--overwrite` est explicite afin d’éviter un remplacement accidentel. Les validateurs de couche sont des programmes indépendants avec code de sortie.

## 15. Bronze

Bronze applique un schéma explicite de chaînes afin de préserver les valeurs invalides au lieu de les convertir prématurément en NULL. Il ajoute fichier, format, ingestion, batch, pipeline et partitions de date événement. Le Parquet Snappy diminue la taille et permet projection de colonnes, predicate pushdown et partition pruning.

## 16. Silver

Silver caste les colonnes, normalise les valeurs et évalue les règles avec des expressions Spark natives. Un dédoublonnage déterministe par `measurement_id` évite de compter deux fois une mesure. Les lignes sans erreur deviennent Silver ; les autres vont en quarantaine. Sur le run 1M, 980 872 lignes ont été validées et 19 128 rejetées, avec conservation exacte du million d’entrées.

## 17. Qualité

Les règles couvrent obligatoire, timestamp, identifiants, référentiel, états, types numériques, négatifs, plages physiques, cohérence état-production, maintenance, énergie et énergie spécifique. L’étiquette pédagogique d’injection n’est jamais utilisée pour décider la validité. Cela distingue la mesure indépendante de la vérité de génération.

## 18. Quarantaine

Chaque ligne rejetée garde l’original en JSON et une cause exploitable : rule ID, code, message, sévérité, timestamp, batch et pipeline. La quarantaine permet de corriger ou expliquer sans perdre les données. Une ligne n’est comptée qu’une fois même si elle viole plusieurs règles.

## 19. Gold

Les tables Gold fournissent KPI par équipement/heure, équipement/jour, site/jour, qualité, alarmes et performance pipeline. La consommation spécifique est pondérée : somme énergie divisée par somme production. La disponibilité est `RUNNING / (RUNNING + STOPPED + IDLE)` ; la maintenance planifiée est exclue du temps requis et IDLE reste un temps disponible non productif.

## 20. Spark SQL

Des tables externes Parquet sont créées et leurs partitions réparées dans chaque session. Dix requêtes couvrent top production, énergie, consommation spécifique, arrêts, rejets, disponibilité, journée énergivore, alarmes, tendance production et maintenance. Le runner découpe les instructions, mesure chacune et peut afficher le plan physique. Le fichier principal a réellement pris 18,314 s pour onze instructions lors du run documenté.

## 21. Streaming

Le producteur envoie du JSON avec temps événement et peut retarder un pourcentage d’événements. Spark parse avec un schéma explicite, ajoute processing time et latence, puis écrit Bronze en append. Une seconde requête utilise event time, watermark 10 minutes et fenêtres 5 minutes. Les checkpoints HDFS rendent la reprise des offsets et de l’état possible. L’essai réel a écrit 80 messages Bronze et 62 agrégats de fenêtres ; le validateur a réussi.

## 22. Dashboard

Streamlit est retenu face à Superset et Power BI : moins de services, contrôle de version complet, démarrage Docker simple, suffisance pour un prototype de deux mois. Les petites tables Gold sont exportées de HDFS vers CSV locaux ; le dashboard ne charge jamais le million de mesures. Il affiche volumes, qualité, production, énergie, consommation spécifique, disponibilité, alarmes, performance pipeline et streaming, avec filtres date/site/atelier/équipement/type/état lorsque la table le permet.

## 23. Tests

Les tests unitaires couvrent déterminisme, énergie, énergie spécifique, états, identifiants, qualité et manifestes. Les tests d’intégration utilisent de petits lots et les validateurs Spark. Les contrôles d’infrastructure interrogent HDFS, Spark et Kafka. Les preuves et codes retour sont consignés dans le journal d’avancement.

## 24. Benchmarks

Le protocole mesure les actions Spark, pas la construction paresseuse du DataFrame. Le CSV et le Parquet exécutent le même count/sum, puis une écriture et deux filtres comparent le partitionnement. Le nombre de Workers est observé réellement dans le Master. Les résultats standardisés comprennent timestamp, lignes, Workers, partitions, format, étape, durée, débit, tailles, statut et notes.

## 25. Résultats

Sur 1M lignes, avec deux Workers, le scan/agrégation CSV a pris 5,580 s contre 1,214 s pour Parquet. Avec un Worker, les mêmes scans ont pris 7,561 s et 1,664 s. Les runs 5M et 10M ont aussi été réellement exécutés pour génération, HDFS, Bronze, CSV/Parquet et partitionnement : à 10M, 13,847 s en CSV contre 3,103 s en Parquet, pour 2 088,119 Mio contre 797,336 Mio. Les tableaux complets et réserves méthodologiques figurent dans `docs/benchmarks/results.md`. **Silver/Gold 5M/10M et le volume 20M n’ont pas été exécutés.**

## 26. Scalabilité

Le passage d’un à deux Workers a amélioré le scan CSV et l’écriture Parquet dans cette exécution, ce qui démontre l’usage de plusieurs exécuteurs. Il ne prouve pas une scalabilité linéaire : sur un seul PC, les Workers partagent CPU, disque, réseau virtuel et cache. Un benchmark renforcé utiliserait plusieurs passages randomisés, des machines séparées et des métriques de ressources.

## 27. Difficultés

Les difficultés rencontrées incluent la RAM réelle inférieure au matériel annoncé, la configuration HDFS officielle minimale, le téléchargement Ivy du connecteur Kafka, la découverte des partitions de tables externes et l’export CSV d’une colonne `window` structurée. Les corrections ont été : budget réduit, fichiers de configuration explicites, `spark.jars.ivy=/tmp/.ivy2`, `MSCK REPAIR TABLE` et aplatissement `window.start/window.end`.

## 28. Limites

Le prototype possède un seul PC, un seul NameNode, un broker Kafka, aucun TLS/ACL/Kerberos, aucun métastore persistant, aucune orchestration de production, un benchmark à passage unique et des données entièrement synthétiques. Les limites sont assumées et rendent l’interprétation honnête.

## 29. Perspectives

Après stabilisation, les perspectives seraient : répétitions randomisées 1M/5M/10M, pipeline complet Silver/Gold à 5M/10M sur une machine adaptée, monitoring Prometheus/Grafana, tests de panne contrôlée, cluster multi-hôtes, sécurité, orchestration, registre de schémas et métastore. Iceberg/Delta ne serait pertinent que si des transactions ou mises à jour devenaient nécessaires. Aucun ajout d’IA n’est requis par la problématique.

## 30. Conclusion

Le projet démontre une chaîne Big Data locale complète : stockage HDFS répliqué, traitements Spark distribués, données médaillon contrôlées, SQL, Kafka/streaming stateful, métriques, benchmarks et restitution. Sa valeur académique repose autant sur les preuves et invariants que sur les composants. L’honnêteté sur les données synthétiques, les volumes réellement exécutés et les limites matérielles préserve la crédibilité du résultat.
