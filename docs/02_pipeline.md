# Partie 2 : cahier des charges du pipeline (DAG)

> Objectif : un DAG Airflow lisible, découpé en tâches cohérentes, qui collecte,
> fiabilise et charge les données sans intervention manuelle, et qu'on peut relancer
> sans corrompre la base.
>
> Les décisions s'appuient sur l'exploration : [01_source_donnees.md §8](01_source_donnees.md#8-conséquences-pour-la-conception-du-pipeline-partie-2).

## 1. Vue d'ensemble

```mermaid
flowchart LR
    A[verifier_source] --> B[extraire_brut]
    B --> C[nettoyer]
    C --> D[controler_qualite]
    D --> E[charger_sqlite]
    E --> F[construire_agregats]
    F --> H[publier_synthese]
    H --> I[valider_resultats]
    I --> G[auditer_execution<br/>trigger_rule = all_done]
    B -. pages JSON .-> RAW[(data/raw)]
    C -. Parquet .-> CLEAN[(data/clean)]
    E -. tables .-> DB[(data/eau_potable.db)]
    H -. JSON + CSV .-> EXP[(data/exports)]
    G -. run_audit .-> DB
```


| | |
|---|---|
| DAG | `qualite_eau_potable` (`dags/qualite_eau_potable.py`) |
| Planification | `0 6 1 * *` : le 1er de chaque mois à 6 h (Europe/Paris) |
| `catchup` | `False` : pas de rattrapage, la fenêtre est fixée par la configuration, pas par la date d'exécution |
| `max_active_runs` | 1 : SQLite n'accepte qu'un écrivain à la fois |
| Retries par défaut | 2, délai 2 min avec backoff exponentiel ; timeout de 20 min par tâche |
| XCom | uniquement des chemins de lots et des compteurs, jamais les données |

Le fichier du DAG ne contient que l'orchestration. Toute la logique vit dans le paquet
`dags/eau_potable/`, testable sans Airflow (`pytest`). Le paquet est exclu de l'analyse
des DAG par `dags/.airflowignore`.

## 2. Tâches

| Tâche | Module | Entrée → sortie | Échoue si… | Retries |
|---|---|---|---|---|
| `verifier_source` | `extraction.verifier_source` | périmètre → `count` | périmètre invalide (6 à 12 mois, 1 département), source injoignable, `count = 0` | 2, toutes les 30 s |
| `extraire_brut` | `extraction.extraire_brut` | API → `data/raw/<lot>/page_NNNN.json` + `manifest.json` | 4xx, 5xx persistants, `count` qui change entre pages, `Σ lignes ≠ count` | 2 |
| `nettoyer` | `nettoyage.nettoyer_lot` | lot brut → `data/clean/<lot>/*.parquet` + `resume.json` | lot brut illisible | 0 (déterministe) |
| `controler_qualite` | `qualite.controler_lot` + `validation_gx` | lot nettoyé → `rapport_qualite.json` (Python + Great Expectations) | un contrôle critique échoue (§5) | 0 (déterministe) |
| `charger_sqlite` | `chargement.charger_lot` | lot validé → étoile SQLite (dimensions upsert, faits de la fenêtre remplacés) + `chargement.json` | lot non accepté, volumes en base ≠ lot, erreur SQL (rollback) | 2 |
| `construire_agregats` | `agregats.construire_agregats` | base → `agg_qualite_commune`, `agg_parametres` | erreur SQL (rollback), table agrégée vide | 2 |
| `publier_synthese` | `synthese.publier_synthese` | base → `data/exports/<lot>/synthese.json` + `synthese_communes.csv` | erreur SQL ou d'écriture | 2 |
| `valider_resultats` | `synthese.valider_resultats` | base + export → résumé dans le log + `validation.json` | fenêtre vide, export ≠ base, agrégats ≠ détail, taux hors [0, 100] (§7) | 0 (déterministe) |
| `auditer_execution` | `audit.enregistrer_audit` | états des tâches + fichiers du lot → `run_audit` | une tâche amont a échoué (après avoir écrit l'audit) | 0 |

`<lot>` vaut `<département>_<date_min>_<date_max>/<run_id>` : chaque exécution a son propre
dossier, ce qui garde l'historique et permet de rejouer une étape sur un lot donné.

## 3. Accès à la source

* Pagination : boucle sur `page` avec `size = 5000` ; arrêt sur `next = null`, garde-fou si `data` est vide.
* Retries HTTP (`hubeau_client.get_json`) : 4 tentatives, backoff 5 s → 10 s → 20 s sur
  429, 500, 502, 503, 504, timeout et erreur de connexion. Une 4xx (hors 429) échoue tout de suite.
* Cohérence : `count` doit rester identique sur toutes les pages (sinon la source a bougé
  pendant l'extraction et la pagination par décalage a pu sauter ou dupliquer des lignes), et
  le total reçu doit être égal à `count`.
* Atomicité : écriture dans `<lot>.tmp` puis renommage. Un lot partiel n'est jamais visible.
* Deux niveaux de retry se complètent : le client absorbe les erreurs ponctuelles (502 isolé),
  Airflow relance la tâche entière en cas de panne plus longue.
* Les incidents qu'un nouvel essai ne corrigera pas (4xx hors 429, source vide, périmètre invalide)
  lèvent `AirflowFailException` : la tâche échoue sans consommer ses retries Airflow.

## 4. Nettoyage (zone nettoyée)

| Transformation | Pourquoi |
|---|---|
| Espaces normalisés, chaîne vide → `null` | La conclusion ARS contient des espaces et coupures parasites |
| `date_prelevement` sans `Z`, + `date_jour` et `mois` | Le `Z` est décoratif (heures de bureau locales) ; `mois` sert aux indicateurs mensuels |
| `statut_resultat` ∈ {`quantifie`, `inferieur_seuil`, `superieur_seuil`, `qualitatif`, `non_mesure`, `inconnu`} | `resultat_numerique = 0` veut dire « < seuil » dans 63,7 % des lignes |
| `valeur_numerique` (NULL si sans objet) et `seuil` | Seule valeur agrégeable ; « <0,020 » donne `seuil = 0.02` et pas de valeur |
| `cle_analyse` = SHA-1 de `code_prelevement|code_parametre|code_lieu_analyse|code_commune` | Clé technique issue de Q2 |
| Découpage en étoile : `mesures` (faits), `stations` et `parametres` (dimensions), `prelevements` (faits au grain prélèvement), `prelevement_reseau` | Chaque information à son grain ; `reseaux` est N-N et ne doit pas multiplier les mesures ([03_modele_donnees.md](03_modele_donnees.md)) |
| Station reconstituée : UDI (ou installation amont) × commune ; prélèvement réseau sans UDI unique → rejet `station_indeterminee` | L'API ne publie pas de code de point de surveillance |
| Dimensions : dernière version connue d'un membre (par date de prélèvement) | Un exploitant ou un libellé peut changer dans la fenêtre (SCD de type 1) |
| Conclusion ARS : mots coupés recollés (« sui te » → « suite »), espace avant `.`/`,` retiré, espace ajouté après un point collé (« mesurés.Cependant ») | Le texte source a été mis en forme à largeur fixe puis aplati : 60 des 97 conclusions distinctes ont des espaces au milieu des mots. Deux jetons ne sont soudés que si le mot obtenu existe ailleurs dans le lot et si l'un des deux n'apparaît jamais seul comme mot : « de la » n'est jamais soudé (`nettoyage.reparer_mots_coupes`) |
| `debit` « 70 % » → `debit_pct` = 70.0 | Valeur numérique exploitable ; un texte non converti est listé dans `resume.json` (`debits_illisibles`) |
| Limites et références : séparateur décimal unifié (« <=0.1 µg/L » → « <=0,1 µg/L ») | La source mélange les deux formes pour un même seuil. Le texte reste informatif ([01_source_donnees.md §7](01_source_donnees.md)) |
| Valeurs manquantes, 3 cas : champ obligatoire vide → rejet ; absence structurelle (pas de limite réglementaire, pas d'installation amont, pas de n° CAS, `reference_analyse` des mesures terrain) → `null` conservé ; catégorie descriptive vide (commune, UGE, exploitant, MOA, libellés, unité) → « Non renseigné », code de conformité vide → `NR` | Un `null` structurel a un sens et les contraintes du schéma en dépendent (`code_reseau` nul ⇔ station d'installation) ; une catégorie vide doit rester visible dans les regroupements au lieu de disparaître. `NR` est exclu des taux de conformité comme `S`. Comptes dans `resume.json` : `categories_non_renseignees`, et `valeurs_manquantes_pct` par colonne |
| Valeur physiquement impossible → rejet `valeur_hors_bornes` : pH hors [0, 14], température hors [−1, 40] °C, valeur négative hors °C et « SANS OBJET » | Erreur de saisie ou d'unité certaine. Le contrôle `valeurs_hors_bornes` bloque le lot : 0 cas sur le 35 |
| Valeurs atypiques signalées, jamais supprimées : score robuste \|0,6745 × (x − médiane) / MAD\| > 10, par paramètre (≥ 20 valeurs quantifiées) | Sur le 35, les 15 cas (turbidité 33 NFU, aluminium 593 µg/L, nickel 23,6 µg/L…) sont de vrais incidents, confirmés par une non-conformité ARS : les retirer effacerait ce que le projet doit montrer. Un taux > 0,1 % (`EAU_TAUX_ATYPIQUE_ALERTE_PCT`) trahirait plutôt une erreur d'unité : avertissement |
| Cohérence géographique : commune hors du département ; code commune porté par plusieurs noms | 3 stations sont en Côtes-d'Armor (22208) ou en Mayenne (53125) : usines de Rophemel et Pont Juhel, gérées par le 35 (code d'ouvrage `035…`), donc expliquées. Une commune hors département sans ouvrage du département serait une incohérence (avertissement `coherence_geographique`) |
| Lignes inexploitables → `rejets.parquet` avec un motif et la ligne brute en JSON | Champ obligatoire vide, date invalide ou hors fenêtre, autre département |
| Doublon de `cle_analyse` : 1re occurrence gardée, les suivantes → `rejets.parquet` (`doublon_exact` ou `doublon_conflictuel`) | Une copie exacte (pagination qui relit une ligne) ne fait rien perdre ; deux valeurs différentes pour la même clé ne permettent pas de choisir : le contrôle `doublons_conflictuels` bloque le lot |
| Écriture en Parquet (zstd) avec un schéma explicite (`nettoyage.SCHEMAS`) | Les types survivent au fichier : réels en `float64`, `date_prelevement` en `timestamp`, `date_jour` en `date`, textes nuls = `null` et non chaîne vide. 5 fois plus léger que le CSV (2,2 Mo contre 11 Mo) |
| Noms de colonnes de l'API conservés | Déjà en snake_case et définis par la spécification Hub'Eau : les renommer casserait le lien avec la documentation officielle. Les colonnes dérivées ont un nom propre au projet (`cle_analyse`, `statut_resultat`, `valeur_numerique`, `seuil`, `date_jour`, `mois`) ; les champs inutiles sont écartés (`libelle_parametre_maj`, `libelle_parametre_web`) |

Résultat sur le périmètre réel : 22 037 quantifiés, 44 078 inférieurs au seuil, 16 supérieurs,
2 976 qualitatifs, 75 non mesurés, 0 inconnu, 0 rejet.

## 5. Contrôles de qualité

Deux moteurs alimentent le même `rapport_qualite.json` (champ `outil`). La mise en place de
Great Expectations est détaillée dans [04_great_expectations.md](04_great_expectations.md).

| Contrôle | Outil | Niveau | Règle |
|---|---|---|---|
| `volume_egal_count_api` | Python | critique | lignes brutes = `count` annoncé |
| `coherence_brut_transforme_rejete` | Python | critique | lignes brutes = lignes transformées + lignes rejetées |
| `taux_rejet_pct` | Python | critique | ≤ 1 % de lignes inexploitables, hors doublons exacts (`EAU_TAUX_REJET_MAX_PCT`) |
| `doublons_conflictuels` | Python | critique | 0 clé d'analyse portée par deux lignes aux valeurs différentes |
| `doublons_exacts` | Python | avertissement | 0 copie exacte (sinon la pagination a relu des lignes) |
| `attributs_prelevement_constants` | Python | critique | date, commune, conformité et station identiques sur toutes les lignes d'un prélèvement |
| `attributs_station_stables` / `attributs_parametre_stables` | Python | avertissement | aucun membre de dimension dont les attributs changent dans la fenêtre (hors nom d'UDI) |
| `lot_non_vide` | GX | critique | au moins 1 analyse |
| `unicite_cle_analyse` | GX | critique | 0 doublon de `cle_analyse` |
| `non_vide_<colonne>` | GX | critique | clé, unité, codes et date de prélèvement non vides |
| `domaine_type_parametre` / `domaine_lieu_analyse` / `domaine_type_station` | GX | critique | {N, O} / {T, L} / {reseau, installation} |
| `domaine_statut_resultat` | GX | critique | une des 6 valeurs de `statut_resultat` |
| `taux_resultat_non_interprete_pct` | GX | critique | ≤ 0,5 % de `inconnu` (`mostly = 0.995`) |
| `taux_non_mesure_pct` | GX | avertissement | ≤ 1 % de « N.M. » (`mostly = 0.99`) |
| `unicite_code_prelevement` / `format_mois` | GX | critique | grain et format de `prelevements.parquet` |
| `unicite_code_station` / `unicite_code_parametre` | GX | critique | une ligne par membre de dimension |
| `domaine_conformite_<type>` | GX | critique | valeurs dans {C, N, D, S, NR}, pour chacune des 4 colonnes |
| `valeurs_hors_bornes` | Python | critique | 0 valeur physiquement impossible |
| `taux_valeurs_atypiques_pct` | Python | avertissement | ≤ 0,1 % de valeurs atypiques (gardées) |
| `coherence_geographique` / `commune_code_nom_unique` | Python | avertissement | 0 commune hors département inexpliquée / 1 nom par code commune |
| `format_code_commune` / `format_code_prelevement` / `format_code_parametre` | GX | critique | code INSEE (5 caractères, Corse incluse) / codes numériques |
| `format_code_cas` | GX | avertissement | n° CAS `NNNNNNN-NN-N` |

Un contrôle critique en échec arrête le DAG avant le chargement : la base garde son état
précédent, cohérent. Le rapport est conservé dans tous les cas, et `run_audit` enregistre le
statut qualité et les contrôles en échec.

## 6. Chargement idempotent

Le chargement remplace atomiquement la fenêtre. Dans une seule transaction SQLite, il
met à jour les dimensions `dim_station` et `dim_parametre` (upsert, jamais de suppression : elles
sont partagées entre fenêtres), supprime les prélèvements du département et de la fenêtre, avec
leurs mesures, réseaux et rejets, puis insère le lot (upsert sur la clé primaire). Conséquences :

* relancer le DAG donne exactement le même contenu (vérifié : 2 chargements = 69 182 analyses) ;
* les corrections de l'ARS remplacent les anciennes valeurs, et les lignes supprimées à la source disparaissent ;
* un échec en cours de chargement fait un rollback, sans état intermédiaire ;
* avant `COMMIT`, la base doit contenir exactement le lot validé ; sinon rollback.

Le modèle de données est décrit dans [03_modele_donnees.md](03_modele_donnees.md).

## 7. Agrégats, export de synthèse, validation et audit

`construire_agregats` exécute dans une transaction les fichiers `dags/eau_potable/sql/agregats/*.sql`
(ordre alphabétique) ; chacun reconstruit une table `agg_*`. Ajouter un agrégat revient à ajouter
un fichier SQL, sans toucher au DAG.

`publier_synthese` écrit l'export de synthèse dans `data/exports/<lot>/` :

* `synthese.json` : les 7 indicateurs obligatoires (I1 à I7) et les 2 questions choisies (A, B),
  calculés sur la fenêtre du périmètre. Chaque indicateur porte sa question, sa définition, son
  dénominateur et ses limites ;
* `synthese_communes.csv` (séparateur `;`, ouvrable dans un tableur) : une ligne par commune,
  triée par nombre de contrôles (prélèvements), avec analyses et non-conformités.

`valider_resultats` est la requête de validation finale. Elle relit la base et l'export, affiche
un tableau dans le log, écrit `validation.json` et échoue si l'un des contrôles échoue :

| Contrôle | Règle |
|---|---|
| `analyses_fenetre_non_vide`, `prelevements_fenetre_non_vide` | la fenêtre contient des données |
| `export_i1_analyses = base`, `export_i1_prelevements = base` | l'export correspond à la base finale |
| `export_csv_communes = i2`, `export_csv_somme_prelevements`, `export_i6_somme_prelevements` | les vues de l'export (communes, mois) retombent sur le total |
| `agg_communes_analyses = detail`, `agg_parametres_analyses = detail`, `agg_communes_prelevements = detail`, `agg_mois_prelevements = detail` | les tables `agg_*` retombent sur les tables de faits (département) |
| `agg_taux_hors_0_100` | aucun taux de conformité hors de [0, 100] |

Résultat sur le périmètre 35 : 12 contrôles OK, 69 182 analyses, 1 023 prélèvements, 312 communes,
commune la plus contrôlée : Rennes (36 prélèvements).

`auditer_execution` tourne même si une tâche amont échoue (`trigger_rule = all_done`). Elle lit
l'état de chaque tâche (`ti.get_task_states`) et les fichiers du lot, écrit une ligne `run_audit`,
puis échoue si l'exécution a échoué : le DAG reste rouge et le motif est dans le log. Un fichier
du lot n'est relu que si la tâche qui l'écrit a tourné pendant cette tentative : après un
« Clear », les volumes d'une tentative précédente ne sont pas repris.

## 7 bis. Scénarios de démonstration (joués le 2026-12-03)

| Scénario | Manipulation | Résultat observé |
|---|---|---|
| Nominal | exécution planifiée | toutes les tâches vertes ; 69 182 lignes extraites = transformées = chargées |
| Relance identique | `airflow dags trigger …` sans changer la configuration | succès, toujours 69 182 analyses (aucun doublon) |
| Qualité invalide | `EAU_TAUX_REJET_MAX_PCT=-1 docker compose up -d --force-recreate` | `controler_qualite` en échec (`taux_rejet_pct`), `charger_sqlite` jamais exécuté, base inchangée |
| Source indisponible | `HUBEAU_BASE_URL=https://url-invalide.example HUBEAU_MAX_RETRIES=2 HUBEAU_BACKOFF_S=2 docker compose up -d --force-recreate` | 3 tentatives Airflow × 2 tentatives HTTP visibles dans les logs, puis échec de `verifier_source` |
| Ligne rejetée | test `test_ligne_incomplete_rejetee_conservee_avec_motif` | ligne conservée dans `rejets` avec le motif `champ_obligatoire_vide:code_commune` |

Revenir à la configuration normale : `docker compose up -d --force-recreate`.

### API Hub'Eau en panne : mode rejeu

Hub'Eau connaît des coupures réelles (observées le 2026-12-03). Le DAG a un paramètre
`rejouer_dernier_lot_brut` (case à cocher dans le formulaire *Trigger* de l'interface) :

* `verifier_source` et `extraire_brut` n'appellent pas l'API ; le dernier lot brut téléchargé
  depuis l'API est copié dans le dossier de l'exécution, avec `source: "rejeu"` et `rejeu_de` dans
  son manifeste ;
* nettoyage, contrôles qualité, chargement, agrégats et audit s'exécutent normalement ;
* `run_audit.source_donnees` vaut `rejeu:<run_id d'origine>` (sinon `api`) : on ne confond jamais
  des données rejouées avec une extraction fraîche ;
* sans lot brut disponible, l'exécution échoue immédiatement avec un message explicite.

Le paramètre est désactivé par défaut : le scénario « source indisponible » échoue toujours,
comme l'exige l'énoncé. Testé le 2026-12-03 avec `HUBEAU_BASE_URL=https://url-invalide.example` :
7 tâches vertes, 69 182 analyses.

En ligne de commande :
`docker exec tp-eau-airflow airflow dags trigger qualite_eau_potable -c '{"rejouer_dernier_lot_brut": true}'`

## 8. Exploitation

| Besoin | Commande |
|---|---|
| Lancer Airflow | `docker compose up -d`, puis http://localhost:8080 |
| Déclencher | bouton ▶ sur `qualite_eau_potable`, ou `docker exec tp-eau-airflow airflow dags trigger qualite_eau_potable` |
| Simuler une panne de la source | voir §7 bis |
| Changer de périmètre | `EAU_CODE_DEPARTEMENT=23 EAU_NOM_DEPARTEMENT=Creuse docker compose up -d --force-recreate` |
| Tests unitaires | `pip install -r requirements-dev.txt && pytest` |

## 9. Limites

* Airflow `standalone` (un conteneur, SQLite, accès admin sans mot de passe) : configuration de TP, pas de production.
* Les zones brute et nettoyée ne sont jamais purgées : prévoir une rétention si le DAG tourne longtemps.
* Si la source change pendant l'extraction, la tâche échoue puis est relancée, mais rien ne garantit
  qu'une nouvelle tentative tombe sur une source stable.
* Les seuils de qualité (1 %, 0,5 %) sont des choix d'équipe, pas des normes.
