SHOW TABLES IN lakehouse.bronze;
SHOW TABLES IN lakehouse.silver;
SHOW TABLES IN lakehouse.gold;
SELECT COUNT(*) AS nb_lignes FROM lakehouse.gold.fait_ventes;
SELECT * FROM lakehouse.gold.fait_ventes LIMIT 10;
SELECT * FROM lakehouse.silver.quarantaine LIMIT 10;
