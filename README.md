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
| 2. Cahier des charges du pipeline (DAG) | à faire | — |
| 3. Modèle de données | à faire | — |
| 4. Indicateurs métier | à faire | — |

## Arborescence

```
.
├── dags/
│   └── eau_potable/
│       └── config.py            # SEUL endroit où le périmètre et l'accès API sont définis
├── exploration/
│   ├── explore_api.py           # exploration et profilage reproductibles (jalon 1)
│   └── .cache/                  # extraction complète (hors Git)
├── data_sample/
│   └── exemple_reponse_api.json # réponse brute de l'API (5 lignes)
├── docs/
│   ├── 01_source_donnees.md     # grain, clés, pagination, dictionnaire des champs, Q1 à Q4
│   └── exploration_stats.json   # statistiques produites par explore_api.py
└── requirements.txt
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
