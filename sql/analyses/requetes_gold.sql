-- Requêtes analytiques Spark SQL sur la zone gold (étape 4 du sujet).
-- Elles exploitent le schéma en étoile : table de faits fait_ventes + dimensions temps, produit,
-- géographie et vendeur. Exécution et affichage des résultats :
--   docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
--     --driver-memory 512m --executor-memory 1g --total-executor-cores 1 \
--     /opt/spark-apps/batch/run_sql.py /opt/sql/analyses/requetes_gold.sql
--
-- Conventions communes :
--   * une vente compte si la commande n'est ni annulée ni indisponible (colonne est_vendue) ;
--   * fait_ventes a une ligne par ARTICLE : les mesures propres à la commande (délai, retard,
--     note, paiement) y sont répétées sur chaque article ; on les ramène à une ligne par commande
--     avant de les moyenner, sinon les grosses commandes pèseraient plus que les petites ;
--   * les analyses de comportement (logistique, satisfaction, paiement, vendeurs) portent sur
--     origine = 'reel' : les commandes synthétiques sont des copies décalées dans le temps des
--     commandes réelles et ne feraient que répéter les mêmes valeurs.


-- Requête 1 : évolution annuelle du chiffre d'affaires et taux de croissance.
-- Question : comment le CA évolue-t-il d'une année sur l'autre, pour les données réelles et
-- pour l'historique synthétique ?
-- Technique : jointure fait / dimension temps, agrégation par année, fonction de fenêtre LAG
-- pour comparer chaque année à la précédente (NULL la première année).
-- Lecture : nb_mois signale les années incomplètes (Olist commence en septembre 2016,
-- l'historique synthétique s'arrête à la date de génération) : leur croissance n'est pas
-- comparable et doit être lue avec nb_mois.
WITH ca_annuel AS (
  SELECT t.annee,
         f.origine,
         SUM(f.montant)             AS ca,
         COUNT(DISTINCT f.order_id) AS nb_commandes,
         COUNT(DISTINCT t.mois)     AS nb_mois
  FROM lakehouse.gold.fait_ventes f
  JOIN lakehouse.gold.dim_temps t ON f.temps_key = t.temps_key
  WHERE f.est_vendue
  GROUP BY t.annee, f.origine
)
SELECT annee,
       origine,
       nb_mois,
       ca,
       nb_commandes,
       ROUND(100 * (ca - LAG(ca) OVER (PARTITION BY origine ORDER BY annee))
                 / LAG(ca) OVER (PARTITION BY origine ORDER BY annee), 1) AS croissance_pct
FROM ca_annuel
ORDER BY origine, annee;


-- Requête 2 : analyse de Pareto des catégories (règle des 80/20).
-- Question : combien de catégories suffisent pour faire 80 % du chiffre d'affaires réel ?
-- Technique : somme cumulée par fonction de fenêtre (ROWS BETWEEN UNBOUNDED PRECEDING AND
-- CURRENT ROW) rapportée au total (SUM ... OVER ()). Une catégorie est « dans les 80 % » si le
-- cumul AVANT elle n'avait pas encore atteint 80 %.
WITH ca_categorie AS (
  SELECT p.categorie, SUM(f.montant) AS ca
  FROM lakehouse.gold.fait_ventes f
  JOIN lakehouse.gold.dim_produit p ON f.produit_key = p.produit_key
  WHERE f.est_vendue AND f.origine = 'reel'
  GROUP BY p.categorie
),
cumul AS (
  SELECT categorie,
         ca,
         ROW_NUMBER() OVER (ORDER BY ca DESC, categorie) AS rang,
         ca / SUM(ca) OVER () AS part,
         SUM(ca) OVER (ORDER BY ca DESC, categorie ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
           / SUM(ca) OVER () AS part_cumulee
  FROM ca_categorie
)
SELECT rang,
       categorie,
       ca,
       ROUND(100 * part, 2)              AS part_pct,
       ROUND(100 * part_cumulee, 2)      AS part_cumulee_pct,
       (part_cumulee - part) < 0.8       AS dans_les_80_pct
FROM cumul
ORDER BY rang;


-- Requête 3 : performance logistique par État et par région du client.
-- Question : quels États sont les moins bien servis (délai, retards) et la satisfaction suit-elle ?
-- Technique : passage au grain commande (DISTINCT), jointure avec la dimension géographique,
-- agrégats conditionnels (taux de retard = moyenne d'un booléen converti en 0/1).
WITH commandes_livrees AS (
  SELECT DISTINCT order_id, etat_client, delai_livraison_jours, en_retard, note_avis
  FROM lakehouse.gold.fait_ventes
  WHERE origine = 'reel' AND delai_livraison_jours IS NOT NULL
)
SELECT g.region,
       g.etat_key                                        AS etat,
       g.nom_etat,
       COUNT(*)                                          AS nb_commandes_livrees,
       ROUND(AVG(c.delai_livraison_jours), 1)            AS delai_moyen_jours,
       ROUND(100 * AVG(CAST(c.en_retard AS INT)), 1)     AS taux_retard_pct,
       ROUND(AVG(c.note_avis), 2)                        AS note_moyenne
FROM commandes_livrees c
JOIN lakehouse.gold.dim_geographie g ON c.etat_client = g.etat_key
GROUP BY g.region, g.etat_key, g.nom_etat
ORDER BY delai_moyen_jours DESC;


-- Requête 4 : impact du délai et du retard de livraison sur la satisfaction client.
-- Question : la note laissée par le client baisse-t-elle avec le délai, et surtout avec le retard
-- par rapport à la date promise ?
-- Technique : tranches construites par CASE, regroupement sur deux axes (tranche x retard),
-- part des mauvaises notes (1 ou 2 étoiles) par agrégat conditionnel.
WITH commandes_notees AS (
  SELECT DISTINCT order_id, delai_livraison_jours, en_retard, note_avis
  FROM lakehouse.gold.fait_ventes
  WHERE origine = 'reel' AND delai_livraison_jours IS NOT NULL AND note_avis IS NOT NULL
),
tranches AS (
  SELECT CASE WHEN delai_livraison_jours <= 7  THEN '1. 7 jours ou moins'
              WHEN delai_livraison_jours <= 14 THEN '2. 8 à 14 jours'
              WHEN delai_livraison_jours <= 21 THEN '3. 15 à 21 jours'
              ELSE '4. plus de 21 jours' END AS tranche_delai,
         en_retard,
         note_avis
  FROM commandes_notees
)
SELECT tranche_delai,
       en_retard,
       COUNT(*)                                                    AS nb_commandes,
       ROUND(AVG(note_avis), 2)                                    AS note_moyenne,
       ROUND(100 * AVG(CASE WHEN note_avis <= 2 THEN 1 ELSE 0 END), 1) AS mauvaises_notes_pct
FROM tranches
GROUP BY tranche_delai, en_retard
ORDER BY tranche_delai, en_retard;


-- Requête 5 : les 3 premiers vendeurs de chaque région et leur poids dans la région.
-- Question : le marché est-il concentré sur quelques vendeurs dans chaque région ?
-- Technique : jointure avec la dimension vendeur, classement RANK() par région, part de marché
-- par fenêtre partitionnée (SUM ... OVER (PARTITION BY region)), filtre sur le rang en sous-requête.
-- L'identifiant vendeur (entreprise, pas une personne) est tronqué pour la lisibilité.
WITH ca_vendeur AS (
  SELECT v.region_vendeur,
         f.vendeur_key,
         SUM(f.montant)             AS ca,
         COUNT(DISTINCT f.order_id) AS nb_commandes
  FROM lakehouse.gold.fait_ventes f
  JOIN lakehouse.gold.dim_vendeur v ON f.vendeur_key = v.vendeur_key
  WHERE f.est_vendue AND f.origine = 'reel'
  GROUP BY v.region_vendeur, f.vendeur_key
),
classement AS (
  SELECT region_vendeur,
         vendeur_key,
         ca,
         nb_commandes,
         RANK() OVER (PARTITION BY region_vendeur ORDER BY ca DESC)  AS rang,
         ca / SUM(ca) OVER (PARTITION BY region_vendeur)              AS part_region,
         COUNT(*) OVER (PARTITION BY region_vendeur)                  AS nb_vendeurs_region
  FROM ca_vendeur
)
SELECT region_vendeur,
       rang,
       SUBSTR(vendeur_key, 1, 8) || '…'  AS vendeur,
       ca,
       nb_commandes,
       ROUND(100 * part_region, 2)       AS part_region_pct,
       nb_vendeurs_region
FROM classement
WHERE rang <= 3
ORDER BY region_vendeur, rang;


-- Requête 6 : moyens de paiement selon le montant de la commande.
-- Question : quels moyens de paiement sont utilisés selon le montant, et en combien d'échéances ?
-- Technique : passage au grain commande par GROUP BY (le montant de commande est la somme de
-- ses articles), tranches par CASE, part de chaque moyen DANS sa tranche par une fenêtre sur un
-- agrégat (SUM(COUNT(*)) OVER (PARTITION BY ...)).
WITH commandes AS (
  SELECT order_id,
         FIRST(type_paiement) AS type_paiement,
         FIRST(nb_echeances)  AS nb_echeances,
         SUM(montant)         AS montant_commande
  FROM lakehouse.gold.fait_ventes
  WHERE est_vendue AND origine = 'reel' AND type_paiement IS NOT NULL
  GROUP BY order_id
),
tranches AS (
  SELECT CASE WHEN montant_commande < 50  THEN '1. moins de 50 R$'
              WHEN montant_commande < 150 THEN '2. 50 à 149 R$'
              WHEN montant_commande < 500 THEN '3. 150 à 499 R$'
              ELSE '4. 500 R$ et plus' END AS tranche_montant,
         type_paiement,
         nb_echeances
  FROM commandes
)
SELECT tranche_montant,
       type_paiement,
       COUNT(*)                                                                    AS nb_commandes,
       ROUND(100 * COUNT(*) / SUM(COUNT(*)) OVER (PARTITION BY tranche_montant), 1) AS part_tranche_pct,
       ROUND(AVG(nb_echeances), 1)                                                 AS echeances_moyennes
FROM tranches
GROUP BY tranche_montant, type_paiement
ORDER BY tranche_montant, nb_commandes DESC;


-- Requête 7 : contrôle de représentativité de l'historique synthétique.
-- Question : les données synthétiques respectent-elles la répartition réelle des catégories ?
-- (justifie leur usage pour le volume, cf. fiche de cadrage ; écart attendu proche de 0)
-- Technique : jointure de la table de référence ref_part_categorie (réel) avec la part calculée
-- sur origine = 'synthetique', écart en points de pourcentage.
WITH ca_synthetique AS (
  SELECT p.categorie, SUM(f.montant) AS ca
  FROM lakehouse.gold.fait_ventes f
  JOIN lakehouse.gold.dim_produit p ON f.produit_key = p.produit_key
  WHERE f.est_vendue AND f.origine = 'synthetique'
  GROUP BY p.categorie
),
part_synthetique AS (
  SELECT categorie, ca / SUM(ca) OVER () AS part_ca
  FROM ca_synthetique
)
SELECT r.categorie,
       ROUND(100 * r.part_ca, 2)                              AS part_reelle_pct,
       ROUND(100 * s.part_ca, 2)                              AS part_synthetique_pct,
       ROUND(100 * (COALESCE(s.part_ca, 0) - r.part_ca), 2)   AS ecart_points
FROM lakehouse.gold.ref_part_categorie r
LEFT JOIN part_synthetique s ON r.categorie = s.categorie
ORDER BY r.part_ca DESC
LIMIT 15;


-- Requête 8 : cohérence des cartes batch du tableau de bord avec le schéma en étoile.
-- Question : les documents publiés dans MongoDB (table serving_indicateurs_batch) disent-ils la même
-- chose que la table de faits ? (attendu : 20 et 24 lignes de chaque côté, 0 écart)
-- Technique : recalcul indépendant des 2 cartes depuis fait_ventes, dim_produit et dim_temps
-- (réel + synthétique, ventes uniquement, comme les cartes), puis FULL OUTER JOIN sur le rang :
-- une ligne absente d'un côté, une autre catégorie ou une valeur différente compte comme un écart.
-- NB : la requête 2 (Pareto) porte sur le seul réel ; la carte « CA par catégorie » couvre tout
-- l'historique, d'où des montants différents mais un classement très proche (cf. requête 7).
WITH ca_categorie AS (
  SELECT p.categorie, SUM(f.montant) AS ca
  FROM lakehouse.gold.fait_ventes f
  JOIN lakehouse.gold.dim_produit p ON f.produit_key = p.produit_key
  WHERE f.est_vendue
  GROUP BY p.categorie
),
commandes_heure AS (
  SELECT t.heure, COUNT(DISTINCT f.order_id) AS nb_commandes
  FROM lakehouse.gold.fait_ventes f
  JOIN lakehouse.gold.dim_temps t ON f.temps_key = t.temps_key
  WHERE f.est_vendue
  GROUP BY t.heure
),
attendu AS (
  SELECT 'ca_par_categorie' AS indicateur_id, rang, categorie, valeur
  FROM (SELECT categorie, CAST(ca AS DOUBLE) AS valeur,
               ROW_NUMBER() OVER (ORDER BY ca DESC, categorie) AS rang
        FROM ca_categorie)
  WHERE rang <= 20
  UNION ALL
  SELECT 'commandes_par_heure', heure + 1, CAST(NULL AS STRING), CAST(nb_commandes AS DOUBLE)
  FROM commandes_heure
)
SELECT COALESCE(a.indicateur_id, s.indicateur_id)  AS indicateur_id,
       COUNT(s.rang)                               AS lignes_dashboard,
       COUNT(a.rang)                               AS lignes_recalculees,
       SUM(CASE WHEN a.rang IS NULL OR s.rang IS NULL
                  OR NOT (a.categorie <=> s.categorie)
                  OR ABS(a.valeur - s.valeur) > 0.01 THEN 1 ELSE 0 END) AS ecarts
FROM attendu a
FULL OUTER JOIN lakehouse.gold.serving_indicateurs_batch s
  ON a.indicateur_id = s.indicateur_id AND a.rang = s.rang
GROUP BY COALESCE(a.indicateur_id, s.indicateur_id)
ORDER BY indicateur_id;
