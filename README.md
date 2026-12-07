
# WeatherDataPipeline

## Pipeline de données météorologiques : Batch, Streaming et Restitution

**Auteur :** Donald Mhez BAOUNA  
**Formation :** Master 1 Informatique — Jumeaux numériques  
**Université :** Université Catholique de Lille  
**Module :** Bases de données relationnelles et NoSQL  
**Enseignant :** Massamba GUEYE  
**Année universitaire :** 2026-2027  
**Version cible :** 1.0

---

## 1. Présentation du projet

WeatherDataPipeline est un pipeline complet de collecte,
de traitement, de stockage et de visualisation de données
météorologiques.

Le projet exploite les données publiques de l'API
Open-Meteo pour quatre villes situées dans différents pays.

Il repose sur deux modes de traitement :

- Batch : récupération et traitement des données historiques.
- Streaming : collecte et traitement des données en quasi
  temps réel.

Les données sont conservées dans PostgreSQL.
Redis permet un accès rapide aux dernières mesures et
au classement des températures.

Un tableau de bord Streamlit permet de visualiser
les données historiques et les conditions météorologiques
les plus récentes.

L'ensemble est conteneurisé avec Docker Compose.

## 2. Architecture générale

```mermaid
flowchart TD
    A[API Open-Meteo historique] --> B[Extraction Batch]
    B --> C[Fichiers JSON Lines]
    C --> D[Transformation et validation]
    D --> E[PostgreSQL]
    D --> F[Table batch_rejects]

    G[API Open-Meteo actuelle] --> H[Producteur Python]
    S[Simulation locale] --> H
    H --> I[Kafka weather.measurements]
    I --> J[Consommateur Python]
    J --> E
    J --> K[Redis]
    H --> L[Kafka weather.rejects]
    J --> L

    E --> M[Streamlit - Historique]
    K --> N[Streamlit - Temps réel]
    E -. Reconstruction .-> K
```

## 3. Technologies utilisées

| Technologie | Version | Utilisation |
|---|---|---|
| Python | 3.12.10 | Développement du pipeline |
| PostgreSQL | 17 | Stockage persistant |
| Apache Kafka | 3.9.1 | Diffusion des événements |
| Redis | 7.4 | Stockage des dernières mesures |
| Streamlit | 1.68.0 | Tableau de bord |
| Pandas | 3.1.2 | Manipulation des données |
| Plotly | 7.2.0 | Visualisation graphique |
| Pytest | 9.2.0 | Tests automatisés |
| Docker Compose | V2 ou compatible | Orchestration |
| Git et GitHub | - | Gestion des versions |

## 4. Cadrage

### 4.1. API choisie

Le projet utilise Open-Meteo, une API météorologique
publique permettant de récupérer des données actuelles
et historiques à partir de coordonnées géographiques.

Documentation officielle :

https://open-meteo.com/en/docs

API actuelle :

https://api.open-meteo.com/v1/forecast

API historique :

https://archive-api.open-meteo.com/v1/archive

Ce choix est motivé par :

- La disponibilité de données publiques.
- L'accès gratuit pour un usage non commercial.
- L'absence de clé API pour cet usage.
- La disponibilité de données historiques.
- La possibilité de réaliser des collectes périodiques.
- L'absence de données personnelles.

### 4.2. Stations météorologiques

Dans ce projet, une station désigne un point géographique
interrogé auprès d'Open-Meteo et non nécessairement
une station physique de mesure.

| Identifiant | Ville | Pays | Latitude | Longitude |
|---|---|---|---:|---:|
| LILLE | Lille | France | 50.6292 | 3.0573 |
| PARIS | Paris | France | 48.8566 | 2.3522 |
| LOME | Lomé | Togo | 6.1375 | 1.2123 |
| TORONTO | Toronto | Canada | 43.6532 | -79.3832 |

### 4.3. Variables météorologiques

| Variable Open-Meteo | Champ PostgreSQL | Unité |
|---|---|---|
| temperature_2m | temperature | °C |
| relative_humidity_2m | humidity | % |
| wind_speed_10m | wind_speed | km/h |
| precipitation | precipitation | mm |
| surface_pressure | surface_pressure | hPa |

Toutes les dates sont normalisées en UTC.

### 4.4. Fréquence de collecte et limites de débit

Le producteur interroge Open-Meteo toutes les cinq minutes.

La résolution temporelle des données actuelles est
de quinze minutes.

La fréquence réelle d'actualisation dépend du modèle
météorologique utilisé par Open-Meteo.

Une nouvelle requête ne garantit donc pas une nouvelle
mesure.

Le pipeline peut recevoir plusieurs fois une mesure
possédant le même horodatage.

L'historique utilise une résolution horaire.

La configuration initiale couvre la période du
1er novembre au 30 novembre 2026 inclus.

Les limites indicatives de l'offre gratuite sont :

| Période | Limite |
|---|---:|
| Minute | 600 appels |
| Heure | 5 000 appels |
| Jour | 10 000 appels |
| Mois | 300 000 appels |

Ces limites sont susceptibles d'évoluer.

Référence :

https://open-meteo.com/en/pricing

Avec une collecte toutes les cinq minutes, le producteur
effectue environ 288 requêtes HTTP quotidiennes en
fonctionnement normal, hors nouvelles tentatives.

Une requête interroge les quatre localisations.
Le décompte appliqué par Open-Meteo peut différer du
nombre de requêtes HTTP selon les paramètres utilisés.

### 4.5. Clé naturelle d'une mesure

La clé naturelle retenue est :

```sql
PRIMARY KEY (
    station_id,
    observed_at,
    interval_seconds
)
```

Elle est composée de :

- L'identifiant de la station.
- L'horodatage de la mesure.
- La résolution temporelle de la mesure.

La résolution permet de distinguer les données horaires
du Batch et les données de quinze minutes du Streaming.

Cette clé garantit l'unicité des mesures dans PostgreSQL.

### 4.6. Modélisation PostgreSQL

Le schéma est défini dans `database/init.sql`.

#### Table stations

```sql
CREATE TABLE IF NOT EXISTS stations (
    station_id VARCHAR(20) PRIMARY KEY,
    city VARCHAR(100) NOT NULL,
    country VARCHAR(100) NOT NULL,
    latitude DOUBLE PRECISION NOT NULL,
    longitude DOUBLE PRECISION NOT NULL,
    CHECK (latitude BETWEEN -90 AND 90),
    CHECK (longitude BETWEEN -180 AND 180)
);
```

#### Table weather_measurements

```sql
CREATE TABLE IF NOT EXISTS weather_measurements (
    station_id VARCHAR(20) NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL,
    interval_seconds INTEGER NOT NULL,
    temperature DOUBLE PRECISION NOT NULL,
    humidity DOUBLE PRECISION NOT NULL,
    wind_speed DOUBLE PRECISION NOT NULL,
    precipitation DOUBLE PRECISION NOT NULL,
    surface_pressure DOUBLE PRECISION NOT NULL,
    source VARCHAR(20) NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    PRIMARY KEY (
        station_id,
        observed_at,
        interval_seconds
    ),

    FOREIGN KEY (station_id)
        REFERENCES stations(station_id),

    CHECK (humidity BETWEEN 0 AND 100),
    CHECK (wind_speed >= 0),
    CHECK (precipitation >= 0),
    CHECK (surface_pressure > 0),
    CHECK (interval_seconds IN (900, 3600)),
    CHECK (source IN ('batch', 'streaming'))
);
```

#### Table batch_rejects

```sql
CREATE TABLE IF NOT EXISTS batch_rejects (
    reject_id BIGINT GENERATED ALWAYS AS IDENTITY
        PRIMARY KEY,

    raw_data JSONB NOT NULL,
    reason TEXT NOT NULL,

    rejected_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

Un index unique permet de limiter la duplication
des rejets identiques.

```sql
CREATE UNIQUE INDEX IF NOT EXISTS
    idx_batch_rejects_unique

ON batch_rejects (
    md5(raw_data::text),
    md5(reason)
);
```

### 4.7. Modélisation Redis

Deux structures de données Redis sont utilisées.

#### Hash

Une clé par station :

```text
weather:latest:LILLE
weather:latest:PARIS
weather:latest:LOME
weather:latest:TORONTO
```

Chaque Hash contient les dernières valeurs :

- station_id
- observed_at
- temperature
- humidity
- wind_speed
- precipitation
- surface_pressure
- interval_seconds
- source

Le Hash permet d'accéder directement aux dernières
conditions météorologiques d'une station.

#### Sorted Set

```text
weather:ranking:temperature
```

Chaque membre représente une station.
Son score correspond à sa dernière température.

Cette structure permet de classer les stations
par température sans recalculer le classement
à chaque consultation.

Les mises à jour sont réalisées avec un script Lua
afin de mettre à jour le Hash et le Sorted Set
dans une même opération atomique.

### 4.8. Modélisation Kafka

Deux topics sont utilisés.

| Topic | Partitions | Utilisation |
|---|---:|---|
| weather.measurements | 4 | Mesures météorologiques |
| weather.rejects | 1 | Messages invalides |

La clé Kafka est `station_id`.

Les événements d'une même station sont dirigés
vers la même partition, ce qui permet de conserver
leur ordre de publication.

Cela ne garantit pas que leurs horodatages
sont toujours dans l'ordre chronologique.

## 5. Installation et démarrage rapide

### 5.1. Prérequis

- Git.
- Docker Desktop ou Docker Engine.
- Docker Compose compatible avec le tag !override.
- Une connexion Internet pour récupérer initialement
  les images Docker et les dépendances Python.

Aucune installation locale de PostgreSQL, Kafka,
Redis ou Python n'est nécessaire.

### 5.2. Récupération du projet

```bash
git clone https://github.com/donaldmhez/Final_Projetct_BD.git

cd Final_Projetct_BD
```

Le dépôt étant privé, un accès GitHub autorisé
est nécessaire.

### 5.3. Configuration

Sous Windows PowerShell :

```powershell
Copy-Item .env.example .env
```

Sous Linux ou macOS :

```bash
cp .env.example .env
```

Modifier le mot de passe PostgreSQL dans `.env`.

Le fichier `.env` ne doit jamais être publié sur GitHub.

### 5.4. Démarrage en mode réel

```bash
docker compose up -d --build
```

Accéder au tableau de bord :

http://localhost:8501

Vérifier les services :

```bash
docker compose ps -a
```

Consulter les journaux :

```bash
docker compose logs -f batch producer consumer
```

### 5.5. Démarrage en mode simulation

Ce mode est recommandé pour la correction du projet.

Après la récupération initiale des images et
la construction de l'image applicative :

```bash
docker compose -p weather-simulation -f docker-compose.yml -f docker-compose.simulation.yml up -d
```

Accéder au tableau de bord de simulation :

http://localhost:8502

### 5.6. Arrêt des services

Mode réel :

```bash
docker compose down
```

Mode simulation :

```bash
docker compose -p weather-simulation -f docker-compose.yml -f docker-compose.simulation.yml down
```

Les volumes sont conservés.

L'option `-v` supprime les volumes et leurs données.
Elle ne doit être utilisée que pour une réinitialisation
volontaire.

## 6. Pipeline Batch

### 6.1. Extraction

Le module `batch/extract.py` récupère les données
historiques depuis Open-Meteo.

Les réponses JSON sont conservées dans des fichiers
JSON Lines, à raison d'un objet JSON par localisation.

Exemple :

```text
data/raw/weather_2026-11-01_2026-11-30.jsonl
```

Cette couche brute permet de conserver les données
avant transformation.

### 6.2. Transformation

Le module `batch/transform.py` assure :

- La vérification des unités.
- La vérification des tableaux de données.
- La conversion des types numériques.
- La normalisation des dates en UTC.
- La détection des valeurs manquantes.
- La détection des valeurs invalides.
- La détection des doublons.

Les mesures valides sont séparées des rejets.

### 6.3. Chargement

Le module `batch/load.py` insère les mesures valides
dans PostgreSQL.

L'idempotence repose sur :

```sql
INSERT INTO weather_measurements (...)
VALUES (...)
ON CONFLICT (
    station_id,
    observed_at,
    interval_seconds
)
DO NOTHING;
```

Une mesure déjà présente n'est pas insérée une
deuxième fois.

### 6.4. Chargement incrémental

Le module `batch/incremental.py` recherche le dernier
horodatage enregistré pour chaque station.

Le pipeline détermine ensuite la période restante
à télécharger.

La récupération se fait par journées, car l'API
historique utilise des paramètres de dates.

Une journée partiellement chargée peut donc être
récupérée de nouveau sans duplication en base.

Si la période demandée est déjà chargée,
aucune nouvelle extraction n'est nécessaire.

### 6.5. Gestion des rejets Batch

Les données invalides sont enregistrées dans
la table `batch_rejects`.

Chaque rejet contient :

- La donnée invalide.
- La raison du rejet.
- La date du rejet.

Exemples :

- Température manquante.
- Humidité supérieure à 100 %.
- Valeur non numérique.
- Vitesse du vent négative.
- Mesure dupliquée pendant la transformation.

## 7. Pipeline Streaming

### 7.1. Producteur Kafka

Le module `streaming/producer.py` :

1. Interroge Open-Meteo.
2. Transforme les données reçues.
3. Valide les mesures.
4. Publie les mesures valides dans Kafka.
5. Publie les rejets dans le topic dédié.
6. Attend la prochaine collecte.

Le délai maximal d'une requête HTTP est de 15 secondes.

Trois nouvelles tentatives sont autorisées après
la tentative initiale pour les erreurs temporaires,
notamment les codes HTTP 429 et 5xx.

Un délai exponentiel de 2, 4 puis 8 secondes
est appliqué entre les tentatives.

Le producteur utilise également :

```text
acks=all
enable.idempotence=true
```

Ces paramètres renforcent la fiabilité des publications
Kafka, sans garantir à eux seuls une absence totale
de doublons dans l'ensemble du pipeline.

### 7.2. Consommateur Kafka

Le module `streaming/consumer.py` :

1. Lit un message Kafka.
2. Décode le JSON.
3. Valide la mesure et la clé Kafka.
4. Insère la mesure dans PostgreSQL.
5. Récupère la mesure effectivement stockée.
6. Valide la transaction PostgreSQL.
7. Met à jour Redis.
8. Valide manuellement l'offset Kafka.

La validation automatique des offsets est désactivée.

Un offset n'est validé qu'après la réussite
des opérations nécessaires.

### 7.3. Messages invalides

Un message invalide est publié dans :

```text
weather.rejects
```

Le rejet contient notamment :

- Le contenu brut du message.
- La raison du rejet.
- Le topic d'origine.
- La partition.
- L'offset.

L'offset du message invalide est validé après
confirmation de la publication du rejet.

Le consommateur peut ainsi poursuivre le traitement
des messages suivants.

## 8. Idempotence et reprise après panne

### 8.1. PostgreSQL

La clé primaire composite et la clause
`ON CONFLICT DO NOTHING` empêchent la duplication
des mesures.

En cas de rejeu, la mesure déjà stockée est conservée.

### 8.2. Redis

Redis ne bénéficie pas automatiquement de
l'idempotence de PostgreSQL.

Le script Lua compare l'horodatage reçu avec celui
de la dernière mesure stockée.

- Une mesure plus ancienne est ignorée.
- Une mesure identique ne remplace pas le Hash.
- Une mesure plus récente met à jour le Hash
  et le classement.

En cas de doublon PostgreSQL, le consommateur utilise
les valeurs réellement enregistrées dans PostgreSQL
pour alimenter Redis.

### 8.3. Reprise après panne

| Situation | Comportement |
|---|---|
| Panne avant validation PostgreSQL | Message rejouable |
| Panne après PostgreSQL mais avant Redis | Rejeu sans duplication SQL |
| Panne après Redis mais avant validation de l'offset | Rejeu avec mises à jour idempotentes |
| Perte des données Redis | Reconstruction depuis PostgreSQL |
| Message invalide | Publication dans le topic de rejets |

Le système utilise une logique de traitement
au moins une fois avec des écritures idempotentes.

Il ne repose pas sur une transaction distribuée
entre Kafka, PostgreSQL et Redis.

Un rejet Kafka peut notamment être republié
si une panne intervient avant la validation
de son offset.

### 8.4. Reconstruction de Redis

Le module `common/rebuild_redis.py` récupère
la dernière mesure Streaming de chaque station
depuis PostgreSQL.

Il reconstruit les Hash et le classement Redis.

Cette opération est exécutée automatiquement
au démarrage du consommateur.

Elle peut également être lancée manuellement :

```bash
docker compose run --rm --no-deps consumer python -m common.rebuild_redis
```

PostgreSQL constitue la source persistante
de référence pour les mesures.

## 9. Mode simulation

Le mode simulation permet d'exécuter le pipeline
sans appeler l'API Open-Meteo.

### 9.1. Simulation Batch

Le fichier suivant contient une copie locale
de l'historique météorologique :

```text
data/simulation/history.jsonl
```

Il contient 30 jours de données horaires
pour quatre stations.

Soit :

```text
30 × 24 × 4 = 2 880 mesures
```

Le Batch lit directement ce fichier local.

### 9.2. Simulation Streaming

Le module `streaming/simulation.py` génère
des mesures météorologiques fictives.

Il produit quatre mesures toutes les deux secondes.

Le temps virtuel avance de quinze minutes
à chaque génération.

Les données simulées respectent les contraintes
de validation du pipeline.

### 9.3. Isolation des environnements

Le mode simulation utilise un projet Docker Compose
distinct nommé `weather-simulation`.

| Élément | Mode réel | Simulation |
|---|---:|---:|
| Tableau de bord | 8501 | 8502 |
| PostgreSQL externe | 5433 | 5434 |

Les réseaux et volumes Docker sont distincts.

Cette séparation évite de mélanger les mesures
réelles et les mesures simulées.

Le mode simulation ne nécessite aucun accès à
Open-Meteo pendant son exécution.

Les images Docker et les dépendances doivent
cependant être disponibles localement.

## 10. Tableau de bord Streamlit

Le tableau de bord comporte deux vues principales.

### 10.1. Historique

Les données sont récupérées depuis PostgreSQL.

Fonctionnalités :

- Sélection des stations.
- Sélection de la période.
- Sélection de la résolution temporelle.
- Sélection de l'indicateur météorologique.
- Graphique d'évolution.
- Statistiques descriptives.
- Tableau des mesures.

### 10.2. Temps réel

Les données sont récupérées depuis Redis.

Fonctionnalités :

- Dernière température par station.
- Dernière humidité.
- Vitesse du vent.
- Précipitations.
- Pression atmosphérique.
- Horodatage des dernières mesures.
- Classement des stations par température.
- Actualisation automatique de la vue.

La vue Temps réel affiche les dernières mesures,
et non l'ensemble de l'historique.

## 11. Tests et validation

### 11.1. Tests automatisés

Exécution :

```bash
docker compose build consumer

docker compose run --rm --no-deps consumer python -m pytest tests/ -v
```

| Catégorie | Nombre de tests |
|---|---:|
| API et nouvelles tentatives | 3 |
| Validation des données | 17 |
| Mode simulation | 4 |
| Transformation Batch | 4 |
| Total | 28 |

Les tests unitaires ne nécessitent pas de connexion
aux services PostgreSQL, Kafka et Redis.

### 11.2. Tests d'intégration

Les services concernés doivent être démarrés.

Test PostgreSQL :

```bash
docker compose run --rm --no-deps consumer python -m tests.check_postgres
```

Test des rejets Batch :

```bash
docker compose run --rm --no-deps consumer python -m tests.check_batch_rejects
```

Test des doublons Streaming :

```bash
docker compose run --rm --no-deps consumer python -m tests.check_streaming_duplicates
```

Le test des doublons Streaming republie les mesures
existantes et nécessite un consommateur actif.

### 11.3. Résultats fonctionnels observés

| Test | Résultat observé |
|---|---|
| Chargement initial de 30 jours | 2 880 mesures |
| Rechargement du même historique | 0 nouvelle insertion |
| Doublons historiques ignorés | 2 880 |
| Extension incrémentale de deux jours | 192 nouvelles mesures |
| Historique réel après extension | 3 072 mesures |
| Rejets Batch invalides | 5 rejets |
| Rejets Batch dupliqués | 5 ignorés |
| Rejeu de mesures Streaming | Doublons SQL ignorés |
| Message Kafka invalide | Envoyé au topic de rejets |
| Reconstruction complète de Redis | 4 stations restaurées |
| Reconstruction du classement Redis | 4 stations restaurées |
| Tableau de bord historique | Affichage vérifié |
| Tableau de bord temps réel | Affichage vérifié |
| Simulation Batch | 2 880 mesures chargées |
| Simulation Streaming | Collecte et stockage vérifiés |

Ces résultats proviennent des tests de développement.
Le nombre de mesures Streaming évolue avec le temps.

## 12. Structure du projet

```text
WeatherDataPipeline/
│
├── batch/
│   ├── extract.py
│   ├── transform.py
│   ├── load.py
│   ├── incremental.py
│   └── main.py
│
├── common/
│   ├── config.py
│   ├── stations.py
│   ├── api.py
│   ├── validation.py
│   ├── transform.py
│   ├── postgres.py
│   ├── redis_store.py
│   └── rebuild_redis.py
│
├── streaming/
│   ├── producer.py
│   ├── consumer.py
│   └── simulation.py
│
├── dashboard/
│   └── app.py
│
├── database/
│   └── init.sql
│
├── data/
│   ├── raw/
│   ├── processed/
│   └── simulation/
│       └── history.jsonl
│
├── tests/
│   ├── test_api.py
│   ├── test_validation.py
│   ├── test_simulation.py
│   ├── test_batch.py
│   ├── check_postgres.py
│   ├── check_batch_rejects.py
│   └── check_streaming_duplicates.py
│
├── .env.example
├── .gitignore
├── .dockerignore
├── Dockerfile
├── docker-compose.yml
├── docker-compose.simulation.yml
├── requirements.txt
└── README.md
```

Les fichiers d'initialisation Python ne sont pas
tous représentés dans cette arborescence simplifiée.

## 13. Configuration et sécurité

Le fichier `.env.example` documente les paramètres
nécessaires au fonctionnement du projet.

Le fichier `.env` contient la configuration locale
et doit rester exclu du dépôt Git.

Les services Kafka et Redis ne sont pas directement
exposés sur la machine hôte.

Les ports PostgreSQL et Streamlit sont associés
à l'adresse locale 127.0.0.1.

Les données PostgreSQL, Kafka et Redis sont conservées
dans des volumes Docker.

Cette configuration est destinée à un environnement
pédagogique local et non à un déploiement public
en production.

## 14. Limites et améliorations possibles

Les principales limites identifiées sont :

- Dépendance à Open-Meteo en mode réel.
- Fréquence réelle d'actualisation variable.
- Absence de détection automatique des trous dans
  les périodes historiques déjà chargées.
- Conservation de la première version d'une mesure
  en cas de conflit sur sa clé naturelle.
- Architecture Kafka à un seul broker.
- Absence de haute disponibilité.
- Absence de transaction distribuée entre les services.
- Risque théorique de collision des empreintes MD5
  utilisées pour identifier les rejets identiques.
- Comparaison Redis adaptée aux horodatages UTC
  normalisés à la seconde.
- Temps virtuel de simulation pouvant dépasser
  l'heure réelle.
- Rejeu possible de timestamps simulés après
  redémarrage du générateur.
- Reconstruction Redis au démarrage ou sur
  déclenchement manuel.

Les améliorations possibles sont :

- Ajout d'une API REST avec FastAPI.
- Mise en place d'alertes météorologiques.
- Ajout de nouvelles stations.
- Intégration d'une deuxième API publique.
- Orchestration avancée des traitements Batch.
- Mise en place d'une supervision centralisée.
- Automatisation de la détection des données manquantes.
- Intégration continue avec GitHub Actions.

Ces améliorations ne font pas partie des
fonctionnalités actuellement implémentées.

## 15. Répartition du travail

Le projet a été réalisé individuellement par
Donald Mhez BAOUNA.

Les travaux réalisés comprennent :

- Analyse du cahier des charges.
- Choix et étude de l'API Open-Meteo.
- Conception de l'architecture.
- Modélisation PostgreSQL, Redis et Kafka.
- Développement du traitement Batch.
- Développement du producteur et du consommateur.
- Gestion des doublons et des rejets.
- Gestion des reprises après panne.
- Développement du tableau de bord Streamlit.
- Mise en place du mode simulation.
- Conteneurisation Docker.
- Tests fonctionnels et automatisés.
- Documentation et gestion du dépôt GitHub.

## 16. Utilisation de l'intelligence artificielle

ChatGPT a été utilisé comme outil d'accompagnement
technique et pédagogique pour :

- Expliquer les technologies utilisées.
- Générer et améliorer des portions de code.
- Identifier et corriger des erreurs.
- Préparer les tests.
- Rédiger la documentation technique.


## 17. Sources et références

### Données météorologiques

- Open-Meteo :
  https://open-meteo.com/

- Documentation de l'API actuelle :
  https://open-meteo.com/en/docs

- Documentation de l'API historique :
  https://open-meteo.com/en/docs/historical-weather-api

- Tarification et limites :
  https://open-meteo.com/en/pricing

Les données météorologiques réelles proviennent
d'Open-Meteo et sont utilisées avec attribution,
conformément aux conditions applicables.

### Documentation technique

- Python :
  https://docs.python.org/3.12/

- PostgreSQL :
  https://www.postgresql.org/docs/17/

- Apache Kafka :
  https://kafka.apache.org/documentation/

- Redis :
  https://redis.io/docs/latest/

- Streamlit :
  https://docs.streamlit.io/

- Docker Compose :
  https://docs.docker.com/compose/

- Psycopg :
  https://www.psycopg.org/psycopg3/docs/

- Pytest :
  https://docs.pytest.org/

- Plotly :
  https://plotly.com/python/

### Référence académique

Sujet du projet final :

Un pipeline de données complet :
lots, flux et restitution.

Module Bases de données relationnelles et NoSQL,
Mr Massamba GUEYE, année universitaire 2026-2027.

---

Projet universitaire — Master 1 Jumeaux Numériques
Université Catholique de Lille
