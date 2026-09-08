# Système de notifications industrielles

## Objectif

Le système transforme certaines mesures synthétiques du flux Kafka en incidents
actionnables. Il sépare volontairement la détection, le transport, la livraison
et la restitution afin qu'un échec SMTP ne bloque jamais le traitement Spark.

~~~mermaid
flowchart LR
  M["industrial-measurements"] --> S["Spark Structured Streaming"]
  S --> R["Règles configurées"]
  R --> A["industrial-alerts"]
  A --> N["notification-service"]
  N --> DB["SQLite persistant"]
  N --> SMTP["SMTP Mailpit"]
  N --> DLQ["industrial-alerts-dlq"]
  DB --> API["API HTTP :8085"]
  API --> D["Centre Streamlit"]
  SMTP --> UI["Boîte Mailpit :8025"]
~~~

## Détection

Les règles sont définies dans config/notifications.yml.

- ALERT-ALARM-COUNT déclenche une alerte critique si alarm_count > 0.
- ALERT-HIGH-TEMPERATURE utilise 95 % du maximum synthétique du profil comme
  seuil WARNING et 99 % comme seuil CRITICAL.
- ALERT-HIGH-VIBRATION applique les mêmes ratios à la vibration maximale du
  type d'équipement.

Les seuils restent pédagogiques et synthétiques. Ils ne doivent pas être
présentés comme des seuils officiels de Ciments du Maroc.

Spark publie un JSON dans industrial-alerts. La clé Kafka est equipment_id, ce
qui conserve l'ordre par équipement à l'intérieur d'une partition. alert_id
dépend de la mesure, de la règle, de la partition et de l'offset : une reprise
du checkpoint reproduit le même identifiant.

## Déduplication et cycle de vie

Le service consomme avec le groupe industrial-notification-service et stocke les
incidents dans SQLite. Deux mécanismes évitent le spam :

1. le rejeu exact du même alert_id est idempotent ;
2. les alertes OPEN partageant site + équipement + règle sont regroupées
   pendant le cooldown, fixé à 600 secondes par défaut.

Une montée de WARNING à CRITICAL provoque néanmoins un nouvel envoi. Le compteur
occurrence_count indique combien d'événements ont été regroupés.

Les statuts disponibles sont :

- OPEN : incident à traiter ;
- ACKNOWLEDGED : incident pris en charge ;
- RESOLVED : incident clôturé.

## Livraison SMTP

En local, le service envoie les e-mails à Mailpit. Mailpit capture les messages
sans les transmettre sur Internet. L'interface est disponible sur
<http://localhost:8025>.

Pour un vrai SMTP, renseigner les variables sans inscrire les secrets dans Git :

- SMTP_HOST, SMTP_PORT, SMTP_SENDER, SMTP_RECIPIENTS ;
- SMTP_USERNAME, SMTP_PASSWORD ;
- SMTP_STARTTLS=true si nécessaire.

Le service effectue trois tentatives par défaut. Après échec, l'incident est
marqué FAILED et une enveloppe d'erreur est publiée dans
industrial-alerts-dlq.

## API locale

- GET /health
- GET /stats
- GET /notifications?status=OPEN&limit=200
- POST /notifications/{alert_id}/acknowledge
- POST /notifications/{alert_id}/resolve

L'API sur le port 8085 n'a pas d'authentification : elle est réservée au
prototype local. Une version de production doit ajouter authentification,
autorisation, TLS et journal d'audit utilisateur.

## Démonstration

Démarrer la stack :

~~~powershell
docker compose --profile dashboard up -d --build
~~~

Démarrer le consommateur Spark dans un terminal avec un nouveau checkpoint, puis
le producteur dans un autre terminal. Les commandes complètes sont dans le
runbook.

Interfaces :

- dashboard et traitement des incidents : <http://localhost:8501> ;
- e-mails capturés : <http://localhost:8025> ;
- santé du service : <http://localhost:8085/health>.

Pour une démonstration déterministe sans attendre une mesure aléatoire, publier
un événement d'alerte de test avec la commande documentée dans le runbook.

## Limites

Le prototype utilise un broker Kafka, une base SQLite locale et un SMTP de test.
Il ne démontre ni haute disponibilité, ni envoi réel, ni escalade d'astreinte.
En production, SQLite serait remplacé par PostgreSQL et Mailpit par le relais
SMTP ou la plateforme de messagerie de l'entreprise.

