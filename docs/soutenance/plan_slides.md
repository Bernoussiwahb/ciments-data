# Plan de soutenance — 15 slides

1. **Titre et cadre** — étudiant, EMSI, encadrements, stage ; prototype local et données synthétiques.
2. **Contexte et problématique** — mesures industrielles, Batch + temps réel, question de référence.
3. **Objectifs et périmètre** — ingestion, HDFS, Spark, qualité, Kafka, KPI ; aucune IA.
4. **Architecture globale** — diagramme source → Data Lake → restitution.
5. **Données synthétiques cohérentes** — équipements, états, énergie/production, injections contrôlées.
6. **HDFS** — NameNode, deux DataNodes, blocs, réplication 2 et limite mono-PC.
7. **Spark distribué** — Master, deux Workers, DataFrames, lazy evaluation, partitions/shuffle.
8. **Architecture médaillon** — Raw, Bronze, Silver, Quarantaine, Gold et invariants.
9. **Qualité** — règles déterministes, exemple de rejet, conservation exacte.
10. **KPI et Spark SQL** — ratios pondérés, disponibilité, dix requêtes et plans.
11. **Kafka et streaming** — KRaft, partitions, event/processing time, checkpoints.
12. **Watermark et fenêtres** — tardifs, état 10 minutes, agrégats 5 minutes, métriques.
13. **Benchmarks réels** — 1M, CSV/Parquet, 1/2 Workers, limites du protocole.
14. **Dashboard et démonstration** — filtres, KPI Batch/streaming, observabilité.
15. **Bilan, limites, perspectives** — acquis, mono-PC, sécurité, essais supplémentaires.

Visuels recommandés : six diagrammes Mermaid du dépôt, capture réelle de l’UI HDFS, capture réelle des deux Workers, extrait de quarantaine, graphique `benchmark_duration.svg`, dashboard. Toute capture doit provenir d’une exécution réelle.

