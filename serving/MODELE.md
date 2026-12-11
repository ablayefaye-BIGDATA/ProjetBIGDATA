\# Modèle documentaire MongoDB — `datapulse.indicateurs`



\## Base : `datapulse` — Collection : `indicateurs`



Chaque document représente \*\*un indicateur\*\* (batch ou temps réel) publié pour le tableau de bord Metabase.



\## Champs



| Champ | Type | Description | Exemple |

|---|---|---|---|

| `\_id` | string | Clé stable : `indicateur\_id|categorie|periode` | `"ca\_derniere\_heure\\|"` |

| `indicateur\_id` | string | Identifiant de l'indicateur | `"ca\_derniere\_heure"` |

| `nom` | string | Nom lisible | `"CA de la derniere heure"` |

| `valeur` | double | Valeur numérique | `16991.07` |

| `unite` | string | Unité | `"R$"` |

| `type` | string | `temps\_reel`, `croise` ou `batch` | `"temps\_reel"` |

| `categorie` | string/null | Catégorie (si applicable) | `null` |

| `category` | string/null | Alias de `categorie` (compat. Metabase) | `null` |

| `periode` | string/null | Période (ex. `"2026-12"`, `"17h"`) | `null` |

| `rang` | int/null | Rang (top N) | `null` |

| `window\_end` | string | Fin de fenêtre ISO 8601 | `"2026-12-11T16:35:35Z"` |

| `updated\_at` | string | Dernière mise à jour ISO 8601 | `"2026-12-11T16:35:35Z"` |

| `source` | string | `spark\_streaming` ou `batch` | `"spark\_streaming"` |

| `origine` | string | `reel` ou `synthetique` | `"synthetique"` |



\## Index



| Index | Champs | Usage |

|---|---|---|

| `idx\_indicateur` | `{indicateur\_id: 1}` | Filtre principal (les 8 cartes) |

| `idx\_indicateur\_categorie` | `{indicateur\_id: 1, categorie: 1}` | Top catégories |

| `idx\_updated` | `{updated\_at: -1}` | Tri par fraîcheur |



\## Indicateurs servis (8 cartes Metabase)



\### Temps réel (source : `spark\_streaming`)

\- `ca\_derniere\_heure` — CA de la dernière heure

\- `commandes\_par\_minute` — Commandes par minute

\- `panier\_moyen\_direct` — Panier moyen en direct

\- `top\_categories\_direct` — Top catégories en direct



\### Croisés (source : `spark\_streaming`)

\- `ca\_derniere\_heure\_vs\_historique` — CA vs historique

\- `conversion\_categorie\_direct\_vs\_historique` — Conversion vs historique



\### Batch (source : `batch`, table `gold.serving\_indicateurs\_batch`)

\- `ca\_par\_categorie` — CA par catégorie (20 lignes)

\- `commandes\_par\_heure` — Commandes par heure (24 lignes)



\## Idempotence



\- \*\*Streaming\*\* : `\_id` stable → upsert (écrase la valeur précédente)

\- \*\*Batch\*\* : `\_id` stable par `(indicateur\_id, categorie, periode)` → upsert

