# Installation sous Windows 11 et PowerShell

## 1. Prérequis

Installer Git, Python 3.11/3.12 et Docker Desktop avec le moteur WSL2. Dans Docker Desktop, conserver au moins 8 Gio de mémoire disponible. Vérifier sans modifier l’environnement :

```powershell
git --version
python --version
docker --version
docker compose version
wsl --status
docker info
```

`docker info` doit retourner la section serveur. Si le named pipe Docker est absent, démarrer Docker Desktop et attendre l’état “Engine running”.

## 2. Préparer le dépôt

```powershell
Set-Location C:\ciments_big_data
Copy-Item .env.example .env
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

`.env` est local et ignoré par Git. Aucun secret n’est requis par le prototype.

## 3. Construire et démarrer

```powershell
docker compose config --quiet
docker compose build
docker compose up -d namenode datanode-1 datanode-2 spark-master spark-worker-1 spark-worker-2 kafka
docker compose ps
```

Tous les services doivent devenir `Up`; NameNode, DataNodes, Spark Master et Kafka ont des healthchecks. Les Workers sont visibles à <http://localhost:8080>.

## 4. Vérifier l’infrastructure

```powershell
docker compose exec namenode hdfs dfsadmin -report
docker compose exec namenode hdfs dfs -mkdir -p /smoke
docker compose exec namenode hdfs dfs -touchz /smoke/ready
docker compose exec namenode hdfs fsck /smoke/ready -files -blocks -locations
$master = Invoke-RestMethod http://localhost:8080/json
$master.workers | Select-Object id,state,cores,memory
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list
```

Attendus : deux DataNodes `Live`, facteur HDFS configuré à 2 sur les fichiers non vides, deux Workers `ALIVE`, et accès Kafka sans erreur. Le fichier vide de smoke n’a pas de bloc ; vérifier la réplication sur un fichier de données après ingestion.

## 5. Ports

| Port | Service |
|---:|---|
| 9000 | protocole HDFS NameNode |
| 9870 | UI NameNode |
| 7077 | Spark Master |
| 8080 | UI Spark Master |
| 8081 / 8082 | UI Workers |
| 9092 | Kafka depuis l’hôte |
| 8501 | Streamlit, profil dashboard |

## 6. Arrêt sûr

```powershell
docker compose --profile dashboard stop dashboard
docker compose stop
```

Pour redémarrer : `docker compose start`. `docker compose down` retire les conteneurs mais conserve par défaut les volumes nommés. `docker compose down --volumes` détruit les données HDFS et Kafka et ne doit jamais être lancé comme simple dépannage.

