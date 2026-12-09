# Pipeline Chicago Taxi

Pipeline local de bout en bout pour ingérer, contrôler et transformer les trajets de taxi de Chicago. Airflow orchestre les tâches, Spark traite les données et RustFS fournit le stockage objet du data lake.

## Architecture

```mermaid
flowchart TD
    A[API SODA Chicago] --> B[Bronze : JSON source et Parquet]
    B --> C{Quality gate Bronze}
    C -->|OK| D[Silver : données normalisées]
    D --> E[Quarantaine : lignes rejetées et motifs]
    D --> F{Quality gate Silver}
    F --> G{Approbation humaine}
    G -->|Rejet| H[Arrêt du pipeline]
    G -->|Approbation| I[Gold : indicateurs analytiques]
    J[(RustFS : stockage objet)] --- B
    J --- D
    J --- E
    J --- I
    K[Airflow] -. orchestre .-> C
    L[(PostgreSQL : métadonnées Airflow)] --- K
```

Les données sont stockées dans le bucket `chicago-taxi-lake`. PostgreSQL héberge uniquement les métadonnées Airflow ; les rapports de qualité et décisions humaines sont conservés dans `state/`.

## Prérequis et lancement

Prérequis : Docker Desktop ou Docker Engine avec Docker Compose, mémoire suffisante pour Spark et accès réseau à l’API SODA de Chicago.

Depuis la racine du dépôt :

```bash
cp .env.example .env
docker compose up --build -d
```

Active puis déclenche le DAG de démonstration :

```bash
docker compose exec airflow-webserver airflow dags unpause chicago_taxi_pipeline
docker compose exec airflow-webserver airflow dags trigger chicago_taxi_pipeline \
  --conf '{"start_date":"2023-06-01","end_date":"2023-06-02"}'
```

Interfaces locales : Airflow sur http://localhost:8080, JupyterLab sur http://localhost:8888 et console RustFS sur http://localhost:9001. Les identifiants locaux sont définis dans `.env.example`.

## Couches et quality gates

Bronze conserve les pages JSON reçues de l’API, leur manifeste et les données brutes en Parquet. Son gate vérifie la présence des pages, colonnes et clés attendues ainsi que la cohérence des volumes.

Silver normalise les types et déduplique les trajets. Les lignes non conformes sont écrites en quarantaine avec un motif. Son gate vérifie la réconciliation des volumes, l’unicité et le taux de rejet maximal.

Après le gate Silver, Airflow attend une décision humaine liée au `run_id`. Pour l’examiner et approuver le lot :

```bash
docker compose exec airflow-webserver airflow dags list-runs -d chicago_taxi_pipeline
RUN_ID='manual__...'
docker compose exec airflow-scheduler python -m chicago_taxi.approval approve \
  --run-id "$RUN_ID" --reason 'Rapports de qualité vérifiés'
```

Pour refuser, remplace `approve` par `reject` : le DAG s’arrête et Gold n’est pas exécuté. Gold produit les métriques quotidiennes et les volumes par zone.

Consulte les résultats et vérifie le data lake :

```bash
docker compose exec airflow-scheduler python -m chicago_taxi.show_results
docker compose exec airflow-scheduler python -m chicago_taxi.lake_admin check \
  --start-date 2023-06-01 --end-date 2023-06-02
```

## Choix techniques

- Airflow gère l’orchestration, les dépendances, les quality gates et l’approbation.
- Spark traite les données en colonnes et écrit les couches analytiques en Parquet.
- RustFS fournit une API S3 locale afin que les couches soient matérialisées dans un vrai stockage objet.
- PostgreSQL sert au backend de métadonnées d’Airflow.
- L’extraction paginée est plafonnée à 10 000 lignes pour rester exécutable localement. Un plafond atteint est signalé comme couverture partielle ; les agrégats ne doivent pas être extrapolés à la journée complète.
- Les lignes rejetées sont gardées en quarantaine afin de rendre les contrôles auditables.

## Exploration métier

Le notebook `notebooks/chicago_taxi_eda.ipynb` examine le schéma source, valeurs manquantes, doublons, distributions et anomalies, puis compare Bronze, Silver, quarantaine et Gold. La fenêtre de démonstration est du 1er juin 2023, avec une borne de fin exclusive.

## Structure

- `compose.yaml`, `Dockerfile` : environnement local.
- `dags/` : orchestration Airflow.
- `src/chicago_taxi/` : extraction, stockage, contrôles et tâches Silver/Gold.
- `notebooks/` : exploration reproductible.
- `tests/` : tests des règles et opérations principales.

## Avec plus de temps

J’augmenterais la couverture temporelle après mesure des ressources, ajouterais des tests d’intégration automatisés, une table de référence pour les zones et une gestion explicite des fuseaux horaires. Pour un déploiement partagé, j’utiliserais un stockage objet managé et un gestionnaire de secrets.
