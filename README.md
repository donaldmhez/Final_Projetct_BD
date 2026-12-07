
# WeatherDataPipeline

## Présentation du projet

Projet final de Bases de Données Relationnelles et NoSQL.

Etudiant: BAOUNA Donald Mhez
Master 1 Jumeaux numériques
Université Catholique de Lille
Année universitaire 2026-2027

Ce projet consiste à concevoir et réaliser un pipeline de données
météorologiques combinant un traitement par lots (Batch) et un
traitement en quasi temps réel (Streaming).

Les données sont récupérées depuis Open-Meteo, stockées dans
PostgreSQL et Redis, puis visualisées dans Streamlit.

## Cadrage

### 1. API choisie

- Nom : Open-Meteo
- Site officiel : https://open-meteo.com/
- Documentation : https://open-meteo.com/en/docs
- API actuelle : https://api.open-meteo.com/v1/forecast
- API historique : https://archive-api.open-meteo.com/v1/archive
- Format : JSON
- Authentification : aucune clé requise pour un usage non commercial.
- Licence des données : CC BY 4.0.
- Données personnelles : aucune.

### 2. Variables météorologiques

| Variable API | Description | Unité |
|---|---|---|
| temperature_2m | Température à 2 mètres | °C |
| relative_humidity_2m | Humidité relative | % |
| wind_speed_10m | Vitesse du vent à 10 mètres | km/h |
| precipitation | Précipitations | mm |
| surface_pressure | Pression atmosphérique de surface | hPa |

### 3. Stations étudiées

Les stations représentent des points géographiques de collecte
et non des stations météorologiques physiques.

| Identifiant | Ville | Pays | Latitude | Longitude |
|---|---|---|---:|---:|
| LILLE | Lille | France | 50.6292 | 3.0573 |
| PARIS | Paris | France | 48.8566 | 2.3522 |
| LOME | Lomé | Togo | 6.1375 | 1.2123 |
| TORONTO | Toronto | Canada | 43.6532 | -79.3832 |

### 4. Fréquence de collecte et limites de débit

Les données actuelles ont une résolution temporelle de 15 minutes.
La fréquence réelle d'actualisation dépend du modèle météorologique.

Les modèles globaux sont généralement actualisés toutes les 6 heures.
Certains modèles régionaux sont actualisés toutes les 1 à 3 heures.

Notre producteur interrogera l'API toutes les 5 minutes.

- Intervalle de collecte : 300 secondes.
- Granularité des données actuelles : 900 secondes.
- Granularité des données historiques : 3600 secondes.
- Fuseau horaire : UTC.

Une interrogation toutes les 5 minutes peut retourner une mesure
déjà collectée. Le pipeline devra donc gérer les doublons.

Limites de l'offre gratuite :

| Période | Limite |
|---|---:|
| Minute | 600 appels |
| Heure | 5 000 appels |
| Jour | 10 000 appels |
| Mois | 300 000 appels |

Une requête HTTP regroupant les quatre villes toutes les
5 minutes représente 288 requêtes HTTP par jour, hors tentatives
supplémentaires. Le décompte du quota API peut être différent
du nombre de requêtes HTTP.

Sources :
- https://open-meteo.com/en/pricing
- https://open-meteo.com/en/terms
- https://open-meteo.com/en/docs/model-updates

### 5. Traitement par lots (Batch)

La période historique initiale retenue est comprise entre
le 1er novembre et le 30 novembre 2026 inclus.

- Nombre de jours : 30.
- Nombre de villes : 4.
- Nombre de mesures horaires attendues par ville : 720.
- Nombre total de mesures attendues : 2880.
- Couche brute : fichiers JSON Lines (JSONL).
- Stockage des données nettoyées : PostgreSQL.

Le chargement sera idempotent et incrémental.
Les données invalides seront enregistrées dans batch_rejects.

### 6. Clé naturelle

La clé naturelle d'une mesure est composée de :

(station_id, observed_at, interval_seconds)

Cette clé permet d'identifier une mesure de manière unique
et de distinguer les données horaires historiques des données
actuelles ayant une résolution de 15 minutes.

### 7. Modélisation PostgreSQL

Le script d'initialisation complet est disponible dans :

[database/init.sql](database/init.sql)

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

    PRIMARY KEY (station_id, observed_at, interval_seconds),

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
    reject_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    raw_data JSONB NOT NULL,
    reason TEXT NOT NULL,
    rejected_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

### 8. Modélisation Redis

| Structure | Clé | Utilisation |
|---|---|---|
| Hash | weather:latest:LILLE | Dernière mesure de Lille |
| Hash | weather:latest:PARIS | Dernière mesure de Paris |
| Hash | weather:latest:LOME | Dernière mesure de Lomé |
| Hash | weather:latest:TORONTO | Dernière mesure de Toronto |
| Sorted Set | weather:ranking:temperature | Classement des températures |

Les Hash permettent de conserver les dernières valeurs
météorologiques de chaque ville.

Le Sorted Set permet de classer les villes selon leur température.

Les commandes HSET et ZADD seront utilisées pour effectuer
des mises à jour idempotentes.

Une vérification atomique de l'horodatage empêchera une ancienne
mesure de remplacer une mesure plus récente.

Les indicateurs Redis pourront être reconstruits depuis PostgreSQL.

### 9. Modélisation Kafka

- Topic principal : weather.measurements
- Topic de rejets : weather.rejects
- Nombre de partitions du topic principal : 4
- Clé Kafka : station_id

Justification : la clé station_id permet de garantir l'ordre
de publication des mesures d'une même station dans une même
partition, tant que le partitionnement reste stable.

### 10. Technologies utilisées

- Python 3.12
- PostgreSQL
- Apache Kafka
- Redis
- Streamlit
- Docker
- Docker Compose
- Git
- GitHub

## Répartition du travail

À compléter par les deux membres du binôme.

## Utilisation de l'intelligence artificielle

ChatGPT est utilisé comme outil d'accompagnement pédagogique,
d'aide à la conception, de documentation et de développement.

Les membres du binôme doivent comprendre, vérifier et être
capables d'expliquer le code produit.

## Sources des données

Données météorologiques fournies par Open-Meteo.

https://open-meteo.com/

Licence : Creative Commons Attribution 4.0 International.
