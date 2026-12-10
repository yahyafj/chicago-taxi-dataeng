# Pipeline Chicago Taxi

Pipeline local de bout en bout pour ingérer, contrôler et transformer les trajets de taxi de Chicago. Airflow orchestre le flux, Spark traite les données et RustFS fournit le stockage objet du data lake.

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

Les fichiers de données sont stockés dans le bucket `chicago-taxi-lake`. Le dossier `state/` contient les rapports de qualité et décisions humaines ; il ne fait pas partie du data lake. PostgreSQL ne stocke que les métadonnées Airflow.

## Prérequis

- Docker Desktop ou Docker Engine avec Docker Compose.
- Accès Internet pour télécharger les images et dépendances au premier build, puis accès à l’API SODA de la Ville de Chicago pour extraire les données.
- Mémoire suffisante pour exécuter Spark en local.

## Lancement pas à pas

Depuis la racine du dépôt :

```bash
cp .env.example .env
docker compose up --build -d
docker compose ps
```

Tests unitaires optionnels (après le build) :

```bash
docker compose run --rm --no-deps -v ./tests:/opt/airflow/tests airflow-init \
  python -m unittest discover -s /opt/airflow/tests -v
```

Le premier lancement construit les conteneurs, démarre le stockage objet et PostgreSQL, crée le bucket, puis lance Airflow et JupyterLab.

Active le DAG et lance la fenêtre de démonstration :

```bash
docker compose exec airflow-webserver airflow dags unpause chicago_taxi_pipeline
docker compose exec airflow-webserver airflow dags trigger chicago_taxi_pipeline \
  --conf '{"start_date":"2023-06-01","end_date":"2023-06-02"}'
```

Interfaces locales :

- Airflow : [http://localhost:8080](http://localhost:8080), identifiants locaux `admin` / `admin`.
- JupyterLab : [http://localhost:8888](http://localhost:8888), token défini par `JUPYTER_TOKEN` dans `.env`.
- Console RustFS : [http://localhost:9001](http://localhost:9001), identifiants `RUSTFS_ACCESS_KEY` et `RUSTFS_SECRET_KEY` dans `.env`.

Les valeurs de `.env.example` conviennent uniquement au lancement local. Les interfaces sont liées à `127.0.0.1`. Si un port est déjà utilisé, modifie la variable correspondante dans `.env` (`AIRFLOW_HOST_PORT`, `JUPYTER_HOST_PORT`, `RUSTFS_API_HOST_PORT` ou `RUSTFS_CONSOLE_HOST_PORT`), puis relance `docker compose up --build -d`.

## Flux de données et contrôles

Bronze conserve les pages JSON reçues de l’API, leur manifeste et les données brutes en Parquet. Le premier quality gate vérifie notamment la présence des pages, colonnes et clés attendues ainsi que la cohérence des volumes.

Silver normalise les types, retire les doublons et sépare les lignes non conformes dans `quarantine/` avec un motif de rejet. Le deuxième gate contrôle la réconciliation des volumes, l’unicité, les règles de validité et le taux de rejet maximal.

Après le gate Silver, le DAG attend une décision humaine associée au `run_id`. Pour examiner le rapport et prendre une décision :

```bash
docker compose exec airflow-webserver airflow dags list-runs -d chicago_taxi_pipeline
RUN_ID='manual__...'
docker compose exec airflow-scheduler python -m chicago_taxi.approval approve \
  --run-id "$RUN_ID" --reason 'Rapports de qualité vérifiés'
```

Pour refuser le lot, remplace `approve` par `reject`. Le refus arrête le flux et Gold n’est pas exécuté. Les rapports sont dans `state/quality_reports/` et les décisions dans `state/approvals/`.

Gold expose les métriques quotidiennes et les volumes par zone de prise en charge. Pour vérifier les objets du lake et consulter les agrégats :

```bash
docker compose exec airflow-scheduler python -m chicago_taxi.lake_admin check \
  --start-date 2023-06-01 --end-date 2023-06-02
docker compose exec airflow-scheduler python -m chicago_taxi.show_results
```

## Stockage du data lake

```text
s3://chicago-taxi-lake/
├── bronze/<fenêtre>/raw_pages/   # Pages source JSON
├── bronze/<fenêtre>/             # Manifeste et Parquet brut
├── silver/<fenêtre>/             # Parquet nettoyé
├── quarantine/<fenêtre>/         # Lignes rejetées avec reject_reason
└── gold/<fenêtre>/
    ├── daily_metrics/            # Trajets, revenu et durée moyenne par jour
    └── top_pickup_areas/         # Volumes par zone de prise en charge
```

Spark lit et écrit les fichiers Parquet avec l’interface S3A. RustFS est utilisé pour permettre une exécution locale avec stockage objet. Les sorties sont préparées sous un préfixe temporaire avant publication. Le stockage objet ne garantit pas un renommage atomique de répertoires ; en cas d’échec de copie, vérifier les logs puis relancer la fenêtre.

Les données et métadonnées persistent après `docker compose down` grâce aux volumes Docker. `docker compose down -v` supprime ces volumes.

## Exploration métier

Le notebook [notebooks/chicago_taxi_eda.ipynb](notebooks/chicago_taxi_eda.ipynb) explore les données brutes, leur schéma, valeurs manquantes, doublons et distributions. Il compare ensuite Bronze, Silver et la quarantaine, et examine les montants, durées, paiements, compagnies et zones de prise en charge.

La fenêtre de démonstration est `[2023-06-01, 2023-06-02)`. L’extraction est paginée et plafonnée à 10 000 lignes pour rester adaptée à un lancement local. Les résultats de Gold portent sur le lot extrait, pas nécessairement sur la journée complète. La borne de fin est exclusive.

## Choix techniques et arbitrages

- Airflow orchestre les contrôles et impose l’ordre gate Bronze → Silver → gate Silver → approbation → Gold.
- Spark traite les fichiers en colonnes et écrit les couches analytiques en Parquet.
- RustFS expose une API compatible S3 afin que les couches du lake soient réellement stockées en objets.
- PostgreSQL sert uniquement au backend de métadonnées d’Airflow.
- L’extraction est bornée pour rendre le scénario reproductible en local ; un plafond atteint est signalé comme couverture partielle.
- Les lignes rejetées sont conservées en quarantaine pour faciliter leur analyse plutôt que supprimées silencieusement.

## Structure du dépôt

- `compose.yaml`, `Dockerfile` : services et environnement local.
- `dags/` : orchestration Airflow.
- `src/chicago_taxi/bronze.py` : extraction paginée et conservation de la source.
- `src/chicago_taxi/silver/` : transformation Silver et sa documentation.
- `src/chicago_taxi/gold/` : agrégats Gold et leur documentation.
- `src/chicago_taxi/quality.py` : quality gates.
- `src/chicago_taxi/storage.py` : accès au stockage objet.
- `notebooks/` : exploration de données.
- `tests/` : tests unitaires des règles et opérations principales.

## Avec plus de temps
## Avec plus de temps

Plusieurs évolutions permettraient d'industrialiser davantage cette solution :

- **Idempotence :** renforcer et formaliser les mécanismes permettant de rejouer un même traitement sans générer de doublons ni altérer les données déjà publiées, notamment lors des réexécutions après incident.
- **Montée en charge :** augmenter progressivement la couverture temporelle et les volumes traités.
- **Tests automatisés :** renforcer la couverture avec des tests d'intégration sur des jeux de données représentatifs, notamment pour valider la cohérence entre les différentes couches.
- **Enrichissement métier :** compléter la couverture géographique à l'aide d'une table de référence permettant de mieux prendre en charge les zones et les identifiants géographiques.
- **Gestion temporelle :** formaliser les règles de gestion des fuseaux horaires afin de garantir la cohérence des analyses temporelles.
