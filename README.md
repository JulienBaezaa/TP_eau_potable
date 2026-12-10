# Pipeline Airflow : qualité de l'eau potable (Ille-et-Vilaine)

Pipeline ETL orchestré par Apache Airflow. Il collecte les résultats du contrôle sanitaire de l'eau
distribuée (API Hub'Eau), les fiabilise et produit des indicateurs territoriaux.

| Périmètre | Valeur |
|---|---|
| Source | API Hub'Eau `qualite_eau_potable/resultats_dis` |
| Département | 35, Ille-et-Vilaine |
| Fenêtre | du 2026-01-01 au 2026-06-30 (6 mois civils) |
| Volume | 69 182 analyses, 1 023 prélèvements, 405 paramètres, 312 communes |

## Avancement

| Partie | Statut | Documentation |
|---|---|---|
| 1. Source de données (exploration) | ✅ fait | [docs/01_source_donnees.md](docs/01_source_donnees.md) |
| 2. Cahier des charges du pipeline (DAG) | ✅ fait | [docs/02_pipeline.md](docs/02_pipeline.md) |
| 3. Modèle de données (étoile : `fact_mesure`, `dim_station`, `dim_parametre` + `fact_prelevement`) | ✅ fait | [docs/03_modele_donnees.md](docs/03_modele_donnees.md) |
| Réponses aux questions Q1 à Q22 | ✅ fait | [notebooks/reponses_questions.ipynb](notebooks/reponses_questions.ipynb) |
| 4. Indicateurs métier (export de synthèse + requête de validation) | ✅ fait | [docs/02_pipeline.md §7](docs/02_pipeline.md#7-agrégats-export-de-synthèse-validation-et-audit), [notebook](notebooks/reponses_questions.ipynb) |

## Arborescence

```
.
├── docker-compose.yml           # Airflow 3.4 local (standalone)
├── dags/
│   ├── qualite_eau_potable.py   # le DAG : orchestration seulement
│   └── eau_potable/
│       ├── config.py            # SEUL endroit où le périmètre et l'accès API sont définis
│       ├── hubeau_client.py     # HTTP : retries, pagination
│       ├── extraction.py        # vérifier la source, extraire en zone brute
│       ├── nettoyage.py         # zone brute → zone nettoyée
│       ├── qualite.py           # contrôles critiques / avertissements (volumes, cohérence)
│       ├── validation_gx.py     # contrôles par colonne avec Great Expectations
│       ├── chargement.py        # zone nettoyée → SQLite (idempotent)
│       ├── agregats.py          # tables agg_* depuis sql/agregats/
│       ├── synthese.py          # export de synthèse + requête de validation finale
│       ├── audit.py             # table run_audit (aussi en cas d'échec)
│       └── sql/                 # schema.sql + agregats/*.sql
├── data/                        # raw/ (JSON), clean/ (Parquet), eau_potable.db, exports/ (hors Git)
├── notebooks/
│   └── reponses_questions.ipynb # réponses Q1 à Q22, requêtes sur la base
├── tests/                       # pytest, sans Airflow
├── exploration/
│   ├── explore_api.py           # exploration et profilage reproductibles (jalon 1)
│   └── .cache/                  # extraction complète (hors Git)
├── data_sample/
│   └── exemple_reponse_api.json # réponse brute de l'API (5 lignes)
├── docs/
│   ├── 01_source_donnees.md     # grain, clés, pagination, dictionnaire des champs, Q1 à Q4
│   ├── 04_great_expectations.md # mise en place de Great Expectations (mots-clés)
│   └── exploration_stats.json   # statistiques produites par explore_api.py
└── requirements.txt
```

## Lancer le pipeline

```bash
docker compose up -d            # premier lancement : téléchargement de l'image (quelques minutes)
open http://localhost:8080      # DAG « qualite_eau_potable », bouton ▶
```

La base est produite dans `data/eau_potable.db`, l'export de synthèse dans
`data/exports/<département>_<date_min>_<date_max>/<run_id>/` (`synthese.json`,
`synthese_communes.csv`, `validation.json`). Détails : [docs/02_pipeline.md](docs/02_pipeline.md).

Tests du code des tâches (sans Airflow) :

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
pytest && ruff check dags tests
```

## Démarrage rapide (exploration)

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python exploration/explore_api.py
```

Changer de périmètre sans modifier le code :

```bash
EAU_CODE_DEPARTEMENT=23 EAU_NOM_DEPARTEMENT=Creuse \
EAU_DATE_MIN=2026-01-01 EAU_DATE_MAX=2026-06-30 \
python exploration/explore_api.py --refresh
```
