# Silver

Silver normalise les trajets Bronze avec PySpark. La source est la matérialisation Parquet `s3a://<LAKE_BUCKET>/bronze/start_date=<début>_end_date=<fin>/records` dans le bucket MinIO configuré par `LAKE_BUCKET`.

## Transformations

- conversion de `trip_id` en texte, dates en timestamp, durées et zones en entiers, montants/coordonnées en décimaux ;
- dérivation de `trip_date` à partir de l’heure de départ ;
- envoi en quarantaine des trajets sans clé/horodatages/durée/total valides, avec une colonne `reject_reason` ;
- déduplication des lignes valides sur `trip_id`.

Le quality gate Silver reste une tâche Airflow distincte, exécutée après l’écriture. Il vérifie la réconciliation des volumes, le seuil de rejets (5 % par défaut), l’unicité de `trip_id` et l’absence de lignes invalides survivantes. Un échec bloque l’attente d’approbation et la génération Gold.

## Sorties et relance

Les sorties sont écrites en Parquet dans `s3a://<LAKE_BUCKET>/silver/start_date=<début>_end_date=<fin>/` et `s3a://<LAKE_BUCKET>/quarantine/start_date=<début>_end_date=<fin>/`. Les partitions sont par fenêtre de dates, avec une borne de fin exclusive. Une relance écrit dans un préfixe temporaire, puis remplace les objets de la partition correspondante ; les autres fenêtres ne sont pas touchées. L’API S3 ne fournit pas de renommage de dossier atomique : une panne pendant la copie finale peut nécessiter de relancer la fenêtre.

## Exécution

La voie normale est le DAG complet, qui impose Bronze et son gate en amont :

```bash
docker compose up -d
docker compose exec airflow-webserver airflow dags trigger chicago_taxi_pipeline \
  --conf '{"start_date":"2023-06-01","end_date":"2023-06-02"}'
```

Pour déboguer uniquement cette étape après avoir vérifié que Bronze existe :

```bash
docker compose exec airflow-scheduler python -m chicago_taxi.silver 2023-06-01 2023-06-02
```

Cette commande directe ne lance pas le gate ni l’approbation humaine ; utiliser le DAG pour une exécution livrable.
