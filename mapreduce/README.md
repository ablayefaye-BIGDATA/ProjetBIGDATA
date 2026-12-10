# Comparaison MapReduce / Spark

Étape 4 du sujet : calculer **un même indicateur** avec Hadoop MapReduce puis avec Spark, et
comparer le **temps d'exécution** et le **nombre de lignes de code**.

## Indicateur choisi

Indicateur 6 de la fiche de cadrage : **chiffre d'affaires mensuel par catégorie** (CA, nombre de
commandes, nombre d'articles). Il demande deux jointures (articles ↔ commandes, articles ↔
produits ↔ traduction), un filtre (commandes ni annulées ni indisponibles) et une agrégation.
C'est donc un traitement représentatif, et pas un simple comptage de mots.

Les deux versions lisent **les mêmes fichiers** : les CSV bronze de HDFS, réels et
synthétiques. Cela représente 1 878 723 lignes de commandes et d'articles, soit 457 Mo lus.

| | MapReduce | Spark |
|---|---|---|
| Fichiers | `mapper_jointure.py`, `reducer_jointure.py`, `reducer_somme.py` | `spark_ca_mensuel_categorie.py` |
| Langage | Hadoop Streaming, Python 2.7 (seul Python de l'image Hadoop) | PySpark 3.5, Python 3.8 |
| Déroulement | **2 jobs enchaînés** : (1) jointure côté *reduce* sur `order_id`, catégories des produits chargées depuis le cache distribué (`-files`) ; (2) somme par (mois, catégorie) avec *combiner* | **1 programme** : DataFrames, 2 jointures, `groupBy` |
| Résultat intermédiaire | écrit dans HDFS entre les deux jobs (`/datalake/comparaison/mapreduce_jointure`, 879 714 lignes) | aucun (plan unique optimisé par Catalyst) |
| Ressources | exécuteur local de Hadoop : 1 processus, tâches l'une après l'autre (le cluster n'a pas de YARN) | cluster Spark limité à 1 cœur et 1 Go d'exécuteur |

## Reproduire

```bash
bash mapreduce/run_comparison.sh 2026-12-07   # plateforme démarrée, zone bronze chargée
```

Le script copie les programmes dans les conteneurs et lance les deux jobs MapReduce, puis Spark.
Il vérifie ensuite que les résultats sont identiques et compte les lignes de code.

## Résultats mesurés (10/12/2026, profil léger, poste Windows 11 + Docker Desktop)

### Exactitude

Les trois calculs donnent **exactement le même résultat** :
- 7 812 lignes (mois × catégorie) ;
- CA total 139 975 606,55 R$, 879 714 commandes, 996 077 articles ;
- **0 différence** ligne à ligne entre MapReduce et Spark, et entre MapReduce et la table gold
  `ind_ca_mensuel_categorie`, calculée par un autre chemin (bronze → silver → gold).

### Temps d'exécution (3 exécutions)

| | Exécution 1 | Exécution 2 | Exécution 3 | Moyenne |
|---|---|---|---|---|
| MapReduce, job 1 (jointure) | 71 s | 70 s | 68 s | 70 s |
| MapReduce, job 2 (somme) | 10 s | 10 s | 11 s | 10 s |
| **MapReduce, total** | **81 s** | **80 s** | **79 s** | **80 s** |
| Spark, calcul et écriture | 44,4 s | 44,0 s | 44,1 s | 44 s |
| **Spark, total** (démarrage du driver compris) | **51 s** | **51 s** | **51 s** | **51 s** |

**Spark est 1,6 fois plus rapide** (51 s contre 80 s), alors que les ressources sont
équivalentes (un seul cœur de calcul de part et d'autre).

### Lignes de code

Le compte exclut les commentaires, les docstrings et les lignes vides (`mapreduce/count_loc.py`).

| | Programme | Lancement |
|---|---|---|
| MapReduce | **116 lignes** (53 + 39 + 24) | 2 commandes `hadoop jar` de 8 à 10 options chacune |
| Spark | **55 lignes**, dont 20 pour le calcul lui-même (`ca_mensuel_categorie`) | 1 commande `spark-submit` |

**La version Spark est 2,1 fois plus courte.** Le calcul proprement dit tient en 20 lignes
déclaratives ; le reste est de la lecture de fichiers et des arguments.

## Analyse

**Pourquoi MapReduce est plus lent ici**
- **Deux jobs, et donc un passage par le disque.** Le job 1 écrit 879 714 lignes intermédiaires
  dans HDFS, que le job 2 relit. Spark enchaîne jointures et agrégation dans un seul plan, sans
  écrire de résultat intermédiaire.
- **Tout passe par le tri et le disque.** Toute la sortie du *map* (1,88 million de lignes,
  environ 120 Mo), catégories comprises, est triée et écrite sur disque avant le *reduce*.
  Spark trie aussi pour la grande jointure commandes ↔ articles (jointure par tri-fusion), mais
  il diffuse la petite table des catégories à chaque tâche (*broadcast*), sans *shuffle*. Il
  pré-agrège ensuite en mémoire avec des tables de hachage.
- **Python par tubes.** Hadoop Streaming fait passer chaque ligne en texte entre la JVM et un
  processus Python (dans les deux sens). En PySpark, le calcul DataFrame reste dans la JVM et
  Python ne fait que décrire le plan.

**Ce que MapReduce oblige à écrire soi-même et que Spark fournit**
- la jointure, avec le marquage `O` / `I` des lignes et le regroupement par clé triée dans le reducer ;
- la jointure côté *map* par le cache distribué, pour éviter un troisième job ;
- le *combiner* : il ramène 879 714 lignes à 7 812 avant le transfert, soit 113 fois moins.
  Pour qu'il soit correct, le nombre de commandes doit être transporté comme une somme
  (`centimes,articles,1`), puisqu'un *combiner* peut s'appliquer zéro, une ou plusieurs fois ;
- l'enchaînement des deux jobs et la gestion du dossier intermédiaire.

**Limites de la mesure (à garder en tête)**
- Sans YARN, MapReduce tourne avec l'exécuteur local : pas de lancement de conteneur par tâche.
  Sur un vrai cluster YARN, chaque tâche démarre sa propre JVM, souvent en plusieurs secondes,
  et l'écart en faveur de Spark serait **plus grand**, pas plus petit.
- Spark n'utilise qu'un cœur pour rester comparable. Avec les 2 cœurs du worker, il irait plus vite.
- Les 201 petits fichiers synthétiques ont été regroupés par `CombineTextInputFormat`. Sans
  cela, MapReduce lancerait au moins une tâche *map* par fichier (problème des petits
  fichiers de HDFS).
- Le volume (457 Mo) reste modeste : les deux outils sont faits pour des volumes bien plus
  grands, où le coût fixe de démarrage de Spark (environ 7 s) pèse encore moins.

**Conclusion** : sur ce traitement, Spark est 1,6 fois plus rapide et 2,1 fois plus court, pour
un résultat identique au centime près. MapReduce reste instructif, parce qu'il rend visibles les
étapes que Spark automatise (tri, *shuffle*, jointure, pré-agrégation). Mais pour les
traitements du projet, Spark est le bon choix.
