# Versions et compatibilité

Versions figées le 13 août 2026 après consultation des documentations officielles.

| Composant | Version | Justification |
|---|---:|---|
| Spark / PySpark | 3.5.8 | Branche 3.5 de maintenance, compatible Java 8/11/17 et Python 3.8+. |
| Scala Spark | 2.12 | Correspond au connecteur Kafka `spark-sql-kafka-0-10_2.12`. |
| Java Spark | 17 | Version LTS officiellement supportée par Spark 3.5.8. |
| Hadoop HDFS | 3.4.2 | Version corrective 3.4 officiellement publiée; image ASF lean. |
| Java Hadoop | 11 (image) | Fourni et testé dans l'image officielle `apache/hadoop:3.4.2-lean`. |
| Kafka | 3.9.2 | Dernier correctif de la branche 3.9, image ASF et KRaft stable. |
| Java Kafka | fourni par l'image | Kafka 3.9 supporte Java 8/11/17/21; Java 17 est privilégié. |
| Python hôte | 3.12.10 | Mesuré sur la machine; les traitements distribués utilisent Python de l'image Spark. |
| Docker / Compose | 29.6.1 / 5.2.0 | Mesurés sur la machine. |

Le client Spark 3.5.8 est distribué avec les bibliothèques Hadoop 3 pour HDFS. Hadoop maintient la compatibilité de protocole client/serveur au sein de Hadoop 3; l'accès effectif Spark → HDFS reste un test d'intégration obligatoire avant validation.

Kafka fonctionne en mode KRaft combiné broker/contrôleur. Ce choix est adapté à un prototype local, mais pas présenté comme une topologie Kafka hautement disponible.

Sources officielles consultées :

- <https://spark.apache.org/docs/3.5.8/>
- <https://spark.apache.org/docs/3.5.8/api/python/getting_started/install.html>
- <https://hadoop.apache.org/docs/r3.4.2/>
- <https://hub.docker.com/r/apache/hadoop/tags>
- <https://kafka.apache.org/community/downloads/>
- <https://kafka.apache.org/39/operations/java-version/>
- <https://kafka.apache.org/39/operations/kraft/>
- <https://hub.docker.com/_/spark>
