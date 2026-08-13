# Fil conducteur oral — environ 12 minutes

## 0:00–1:00 — Cadre

« Mon projet répond à une contrainte simple mais structurante : je n’avais pas accès aux données internes. Toutes les mesures sont donc synthétiques, traçables et reproductibles. La plateforme est un prototype local, pas un système de production, et le sujet est exclusivement Big Data, sans intelligence artificielle. »

## 1:00–2:00 — Problématique

Présenter la question de référence, puis les trois difficultés : volume sans saturation mémoire, cohérence/qualité des données, réunion des chemins Batch et streaming dans une architecture explicable.

## 2:00–3:00 — Architecture

Parcourir le diagramme de gauche à droite. Insister sur la séparation stockage/calcul : HDFS stocke, Spark transforme, Kafka transporte, Streamlit restitue. Nommer la solution « Data Lake industriel avec architecture médaillon », pas Lakehouse.

## 3:00–4:00 — Génération

Expliquer le chunking, les neuf profils, les transitions d’état et les formules. Donner l’exemple d’une minute : énergie ≈ puissance/60 ; production nulle en maintenance ; ratio seulement si production > 0. Les erreurs injectées servent au pipeline qualité mais ne décident pas directement de la validité.

## 4:00–5:00 — HDFS et Spark

Expliquer NameNode vs DataNode, bloc et réplication 2. Préciser que les deux DataNodes partagent un PC. Côté Spark, expliquer Driver, Master, Workers, transformations paresseuses et actions. Montrer les deux Workers `ALIVE`.

## 5:00–6:30 — Médaillon et qualité

Raw reste inchangé ; Bronze ajoute métadonnées et Parquet ; Silver caste et valide ; Quarantaine conserve original + raison ; Gold agrège. Dire l’invariant 1M : 980 872 + 19 128 = 1 000 000. Expliquer pourquoi la consommation spécifique est pondérée.

## 6:30–7:30 — SQL

Présenter deux requêtes : équipement le plus productif et disponibilité. Montrer `explain()` si le temps le permet. Dire que les durées sont issues du runner et des manifestes.

## 7:30–9:00 — Streaming

Différencier event time et processing time. Kafka garde les événements ; Spark parse le JSON, écrit Bronze et agrège par fenêtre 5 minutes. Le watermark 10 minutes borne l’état et le checkpoint permet la reprise. L’essai enregistré contient 80 messages et 62 fenêtres validées.

## 9:00–10:30 — Benchmarks

Avec deux Workers, le scan 1M a pris 5,580 s en CSV et 1,214 s en Parquet. À 10M, il a pris 13,847 s contre 3,103 s, et Parquet occupait 797,336 Mio contre 2 088,119 Mio. Avec un Worker, le scan 1M CSV prenait 7,561 s. Dire immédiatement : un passage par scénario, PC partagé, cache possible et pas de généralisation ; 5M/10M ont été menés jusqu’à Bronze/benchmark, pas jusqu’à Silver/Gold ; 20M non exécuté.

## 10:30–11:30 — Dashboard

Montrer que le dashboard lit uniquement de petites tables Gold exportées et pas le dataset brut. Parcourir qualité, production/énergie, streaming et performance.

## 11:30–12:00 — Conclusion

« La réussite est la chaîne prouvée de bout en bout et ses invariants, pas le nombre de technologies. Les perspectives concernent répétitions de benchmarks, plusieurs hôtes, sécurité et observabilité. »
