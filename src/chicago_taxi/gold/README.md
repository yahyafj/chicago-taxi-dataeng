# Gold

Gold lit uniquement les trajets valides de Silver depuis `s3a://<LAKE_BUCKET>/silver/start_date=<début>_end_date=<fin>/`. Dans le DAG, cette étape ne peut démarrer qu’après le quality gate Silver et une décision humaine `approve`.

## Agrégats métier

- `daily_metrics/` : nombre de trajets, somme de `trip_total` et durée moyenne en minutes par `trip_date` ;
- `top_pickup_areas/` : nombre de trajets par `pickup_community_area`, trié par fréquence.

Les deux sorties Parquet sont stockées sous `s3a://<LAKE_BUCKET>/gold/start_date=<début>_end_date=<fin>/`. Les validations en amont sont effectuées par le gate Silver ; l’écriture Gold construit les deux agrégats sous un préfixe temporaire puis publie la partition. Une relance remplace uniquement la fenêtre correspondante. S3 ne garantit pas de renommage de répertoire atomique ; si la publication échoue, relancer la fenêtre après avoir vérifié les logs.

## Exécution et consultation

La voie recommandée est d’approuver le run Airflow après revue du rapport qualité Silver. Gold peut aussi être lancé directement pour déboguer, mais cette commande contourne l’approbation :

```bash
docker compose exec airflow-scheduler python -m chicago_taxi.gold 2023-06-01 2023-06-02
```

Pour afficher la partition Gold par défaut :

```bash
docker compose exec airflow-scheduler python -m chicago_taxi.show_results
```
