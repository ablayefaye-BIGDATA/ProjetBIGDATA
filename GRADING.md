# GRADING - Groupe N - Theme T4

## Acces (identifiants : annexe confidentielle du rapport)
| Interface        | URL                          | Compte      | Rubriques |
|------------------|------------------------------|-------------|-----------|
| Tableau de bord  | https://<domaine>/dashboard  | correcteur  | R6, R9    |
| Airflow          | https://<domaine>/airflow    | correcteur  | R2, R8    |
| Kafka UI         | https://<domaine>/kafka      | correcteur  | R3        |
| Spark / HDFS UI  | https://<domaine>/spark      | correcteur  | R5        |
| API (bonus)      | https://<domaine>/api/health | -           | Bonus     |

## Derniere sortie de verify.sh (horodatee)
<copier la sortie ici, et l'URL d'une page de statut si disponible>

## Requetes de verification (resultat attendu)
1. SHOW TABLES IN gold;                                   -> fait_xxx, dim_temps, dim_...
2. SELECT COUNT(*) FROM gold.fait_xxx;                    -> ~N lignes
3. SELECT * FROM gold.fait_xxx.snapshots;                 -> >= 2 instantanes
4. SELECT COUNT(*) FROM gold.fait_xxx VERSION AS OF <id>; -> time travel
5. Requete NoSQL : <commande>                             -> donnees de moins de 5 min

## Ou trouver chaque exigence
| Exigence | Fichier(s)                         |
|----------|------------------------------------|
| Etape 1  | airflow/dags/..., ingestion/...    |
| Etape 2  | ingestion/producer.py              |
| ...      | ...                                |
