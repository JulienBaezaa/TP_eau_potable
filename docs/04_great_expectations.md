# Great Expectations dans le pipeline : mise en place

Great Expectations (**GX Core 1.x**) valide la **zone nettoyée** (les CSV) **avant le chargement**
dans SQLite. Il s'ajoute aux contrôles Python existants : il ne les remplace pas tous.

Fichiers concernés :

* [`dags/eau_potable/validation_gx.py`](../dags/eau_potable/validation_gx.py) : suites, checkpoints, Data Docs ;
* [`dags/eau_potable/qualite.py`](../dags/eau_potable/qualite.py) : fusionne les deux moteurs dans `rapport_qualite.json` ;
* [`tests/test_validation_gx.py`](../tests/test_validation_gx.py) : tests ;
* `requirements.txt` et `docker-compose.yml` : installation.

## 1. Où : le meilleur endroit dans le DAG

```
verifier_source → extraire_brut → nettoyer → [controler_qualite] → charger_sqlite → construire_agregats
                                                    ▲
                                  Python (volumes) + GX (colonnes)
```

**Mots-clés : quality gate, fail fast, zone nettoyée (silver), avant chargement.**

* **Quality gate** : la tâche `controler_qualite` décide si le lot peut être chargé.
* **Fail fast** : un lot douteux est bloqué **avant** d'écrire en base, et la base garde son état précédent, qui est cohérent.
* **Zone nettoyée** : les CSV y sont **typés et normalisés** (`statut_resultat`, `cle_analyse`…). On y valide des règles métier. Sur le JSON brut, on ne pourrait valider que le format.
* **Pas de nouvelle tâche Airflow** : GX est appelé dans la tâche qui existait déjà. Le DAG, `run_audit` et le chargement (qui lit `statut = accepte`) restent inchangés.

## 2. Vocabulaire GX utilisé (du plus général au plus précis)

| Mot-clé GX | Ce que c'est | Dans le projet |
|---|---|---|
| **Data Context** (`mode="ephemeral"`) | Point d'entrée de GX. *Éphémère* = en mémoire, sans dossier `gx/` à versionner | Recréé à chaque exécution, et les suites sont **définies dans le code** |
| **Data Source** (`add_pandas`) | Moteur d'exécution des contrôles | `zone_nettoyee` (pandas) |
| **Data Asset** (`add_dataframe_asset`) | Une table logique | `analyses`, `prelevements` |
| **Batch Definition** (`whole_dataframe`) | Façon de découper l'asset en lots | Tout le DataFrame = un lot |
| **Batch parameters** (`{"dataframe": df}`) | Les données passées au moment de l'exécution | Le CSV relu avec `pandas.read_csv` |
| **Expectation** | Une règle déclarative sur les données | ex. `ExpectColumnValuesToBeUnique("cle_analyse")` |
| **Expectation Suite** | Un ensemble d'Expectations | `analyses__critique`, `analyses__avertissement`, `prelevements__critique` |
| **Validation Definition** | Associe une suite à une Batch Definition | Une par suite |
| **Checkpoint** | Exécute des Validation Definitions puis des **Actions** | `checkpoint_analyses`, `checkpoint_prelevements` |
| **Action** (`UpdateDataDocsAction`) | Ce qui se passe après la validation | Met à jour le rapport HTML |
| **Data Docs** | Rapport HTML des suites et des résultats | `data/clean/<lot>/data_docs/index.html` |
| **`mostly`** | Part minimale de lignes conformes (de 0 à 1) | Traduit les **seuils en %** de `config.py` |
| **`meta`** | Dictionnaire libre attaché à une Expectation | Porte le **nom du contrôle** du projet et son **niveau** |
| **`result_format="SUMMARY"`** | Niveau de détail du résultat | Nombre de valeurs fausses, % et exemples |

## 3. Comment : le déroulé d'une exécution

1. **Import tardif** : `import great_expectations` est **dans la fonction**. Le scheduler Airflow analyse le DAG souvent, et GX est lent à importer.
2. **`GX_ANALYTICS_ENABLED=false`** : la **télémétrie** est coupée, donc aucun appel réseau depuis le worker.
3. **Contexte éphémère** et **site Data Docs** sur le système de fichiers (`TupleFilesystemStoreBackend`), dans le dossier du lot.
4. **`construire_suites(seuils)`** : les Expectations sont construites à partir des **mêmes seuils** que le reste du pipeline (`SeuilsQualite`, variables d'environnement `EAU_*`).
5. Pour chaque fichier, **un Checkpoint** : **lecture CSV** (`dtype=str`, seule la cellule vide vaut *null*, donc « NA » reste du texte), puis `checkpoint.run(batch_parameters=…)`.
6. **Traduction des résultats** : `meta["controle"]` donne le nom du contrôle. Plusieurs Expectations peuvent porter le même nom, par exemple `domaine_conformite` sur 4 colonnes : elles sont **fusionnées** (OK seulement si toutes réussissent).
7. **Fusion** dans `qualite.controler_lot` : contrôles Python + contrôles GX → `rapport_qualite.json`, avec le champ **`outil`** (`python` / `great_expectations`) et le champ **`data_docs`** (chemin du HTML).
8. **Décision** : un contrôle **critique** KO lève `ControleQualiteEchoue`, la tâche échoue et le chargement n'a pas lieu. Un **avertissement** est seulement consigné.

## 4. Quel contrôle va dans quel outil

**Règle** : GX pour les contrôles **par colonne d'une table**, Python pour les contrôles **entre plusieurs sources**.

| Contrôle | Outil | Expectation GX / raison |
|---|---|---|
| `lot_non_vide` | GX | `ExpectTableRowCountToBeBetween(min_value=1)` |
| `unicite_cle_analyse` | GX | `ExpectColumnValuesToBeUnique` (**unicité**) |
| `champs_obligatoires_analyse` *(nouveau)* | GX | `ExpectColumnValuesToNotBeNull` × 6 colonnes (**complétude**) |
| `domaine_type_parametre`, `domaine_lieu_analyse` | GX | `ExpectColumnValuesToBeInSet` (**domaine de valeurs**) |
| `domaine_statut_resultat` *(nouveau)* | GX | `ExpectColumnValuesToBeInSet` (6 statuts) |
| `taux_resultat_non_interprete_pct` | GX | `ExpectColumnValuesToNotBeInSet(["inconnu"], mostly=0.995)` |
| `taux_non_mesure_pct` (avertissement) | GX | Même règle, `mostly=0.99`, dans une **suite séparée** |
| `unicite_code_prelevement` *(nouveau)* | GX | Vérifie le **grain** de `prelevements.csv` |
| `date_prelevement_renseignee`, `format_mois` *(nouveaux)* | GX | `NotBeNull`, `ExpectColumnValuesToMatchRegex` (**format**) |
| `domaine_conformite` | GX | `InSet {C, N, D, S}` × 4 colonnes, les vides étant ignorés par défaut |
| `volume_egal_count_api` | Python | Compare au `count` de l'**API** (métadonnée, pas une colonne) |
| `coherence_brut_transforme_rejete` | Python | **Réconciliation** brut = transformé + rejeté (3 volumes) |
| `taux_rejet_pct` | Python | Calcul sur **deux fichiers** (rejets et lignes brutes) |
| `attributs_prelevement_constants` | Python | Détecté **pendant le nettoyage**, sur les lignes brutes |

**Seuil → `mostly`** : « au plus 0,5 % d'inconnus » s'écrit `mostly = 1 − 0,5/100 = 0,995`.

**Deux niveaux → deux suites** : chaque fichier a une suite `…__critique` (bloquante) et, si besoin, une suite `…__avertissement` (non bloquante). Seul le succès des contrôles critiques compte pour accepter le lot.

## 5. Installation

| Où | Quoi |
|---|---|
| `requirements.txt` | `great_expectations>=1.5,<2` : **version majeure figée**, car l'API 1.x est très différente de la 0.x |
| `docker-compose.yml` | `_PIP_ADDITIONAL_REQUIREMENTS` : pip install au démarrage du conteneur (pratique pour un TP ; en production, on construirait une **image dérivée**) |
| `docker-compose.yml` | `GX_ANALYTICS_ENABLED: "false"` |

Vérifié dans `apache/airflow:3.4.0-python3.12` : GX 1.25.0, pandas 3.1, SQLAlchemy 2.0, `pip check` sans conflit, et les 44 tests passent dans le conteneur.

```bash
docker compose up -d --force-recreate      # le conteneur réinstalle GX au démarrage
pip install -r requirements-dev.txt && pytest   # en local (Python 3.12 recommandé)
```

## 6. Résultats et preuve

* **`rapport_qualite.json`** : chaque contrôle a `nom`, `niveau`, `ok`, `mesure`, `attendu` et `outil`.
* **Data Docs** : ouvrir `data/clean/<dépt>_<début>_<fin>/<run_id>/data_docs/index.html` dans un navigateur. On y voit les suites et le résultat de chaque Expectation, avec des exemples de valeurs fausses.
* **`run_audit`** : continue de lister les contrôles critiques en échec, sans modification.
* **Tests** (`tests/test_validation_gx.py`) :
  * lot valide → les deux outils apparaissent dans le rapport et le HTML existe ;
  * valeur `X` dans `code_type_parametre` → `domaine_type_parametre` KO, avec la mesure `["X"]` ;
  * unité vide → `champs_obligatoires_analyse` bloque le lot ;
  * 20 % de résultats non interprétés → bloqué par `mostly` ;
  * 20 % de « N.M. » → **avertissement** seulement, le lot est accepté.

## 7. Choix et limites

* **Suites dans le code plutôt qu'en JSON** : elles sont versionnées avec le DAG, relues en revue de code et paramétrées par `config.py`.
* **Pas de provider Airflow GX** (`GXValidate…Operator`) : un appel Python dans la tâche existante suffit et évite une dépendance de plus.
* **Mesure d'unicité différente** : GX compte **toutes** les occurrences d'une valeur dupliquée (un doublon donne 2), l'ancien code comptait les lignes en trop (un doublon donnait 1).
* **Coût** : GX est une dépendance lourde (pandas, SQLAlchemy…) et ajoute environ 1 s par validation sur l'échantillon de test. Il faut mesurer ce temps sur le vrai lot (70 000 lignes), mais il reste faible devant l'extraction depuis l'API.
* **Pistes** : une suite GX sur les **tables SQLite** après `charger_sqlite` (Data Source SQL), et des Expectations de **distribution** (`ExpectColumnMeanToBeBetween`…) pour détecter une dérive de la source.
