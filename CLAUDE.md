# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

School project (TP): an Apache Airflow ETL pipeline that pulls drinking-water quality results from the Hub'Eau API (`qualite_eau_potable/resultats_dis`), cleans them, and loads them into a SQLite star schema with aggregates and an exported summary. Default scope: département 35 (Ille-et-Vilaine), 2026-01-01 → 2026-06-30. The code, docs, identifiers and commit messages are in **French**: keep writing them in French.

## Commands

```bash
# Local dev (task code only, Airflow not needed)
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
pytest                                   # pythonpath = dags/ + tests/ (pyproject.toml)
pytest tests/test_nettoyage.py::test_x   # single test
ruff check dags tests                    # line-length 100, rules E,F,I,B

# Run the DAG: Airflow 3.4 standalone in Docker, UI at http://localhost:8080
docker compose up -d                     # DAG "qualite_eau_potable", no login

# Streamlit visualisation (reads data/eau_potable.db, creates .venv on first run)
./visualisation.sh                       # http://localhost:8501
# Commune contours for the map (geo.api.gouv.fr, simplified, committed in visualisation/carte/).
# Re-run only when EAU_CODE_DEPARTEMENT changes; the app shows a message if the file is missing
python visualisation/recuperer_carte.py

# Deployed visualisation on Render (render.yaml): the pipeline stays on SQLite, the site reads a
# PostgreSQL copy. Publish it with Render's "External Database URL" (app reads it if DATABASE_URL set)
DATABASE_URL='postgresql://...' .venv/bin/python visualisation/publier_postgres.py

# API exploration / profiling (writes docs/exploration_stats.json, cache in exploration/.cache/)
python exploration/explore_api.py [--refresh]
```

The scope can be overridden with env vars, both in Docker and locally, without changing code: `EAU_CODE_DEPARTEMENT`, `EAU_NOM_DEPARTEMENT`, `EAU_DATE_MIN`, `EAU_DATE_MAX`, `HUBEAU_*`, `EAU_TAUX_*`. See `dags/eau_potable/config.py`.

## Architecture

- `dags/qualite_eau_potable.py` handles **orchestration only** (TaskFlow API, `airflow.sdk`). All business logic lives in the `dags/eau_potable/` package, which:
  - imports nothing from Airflow and is tested with plain pytest;
  - is excluded from DAG parsing by `dags/.airflowignore`.

  Keep that split: a new task should be a thin wrapper around a package function.
- Task chain: `verifier_source → extraire_brut → nettoyer → controler_qualite → charger_sqlite → construire_agregats → publier_synthese → valider_resultats → auditer_execution`. The last task uses `trigger_rule="all_done"` and writes `run_audit`, even when the run fails. If you add a business task, also add it to `TACHES_METIER`.
- XCom carries only lot paths and counters, never data. Each stage reads the previous zone from disk:
  - `data/raw/` holds the API JSON pages plus `manifest.json`;
  - `data/clean/` holds typed Parquet plus `resume.json` and `rapport_qualite.json`;
  - `data/eau_potable.db` is the SQLite database;
  - `data/exports/<dep>_<dmin>_<dmax>/<run_id>/` holds the exports.

  `STOCKAGE` resolves the `data/` root from `EAU_DATA_DIR`: `/opt/airflow/data` in the container, the repo's `data/` locally.
- `config.py` is the **single source** of scope, API settings and quality thresholds (frozen dataclasses `PERIMETRE`, `SOURCE`, `STOCKAGE`, `SEUILS`). `valider_perimetre` enforces the brief's rules: a 181 to 366 day window and a single département.
- Error handling:
  - `RequeteInvalide`, `SourceVide`, `ValueError` and `AucunLotBrut` are not worth retrying. They are wrapped in `AirflowFailException` so the task fails without retries.
  - `nettoyer`, `controler_qualite` and `valider_resultats` are deterministic and run with `retries=0`.
  - `hubeau_client.py` retries 429 and 5xx with exponential backoff. HTTP 206 means more pages follow.
- Replay mode: the DAG param `rejouer_dernier_lot_brut=True` reprocesses the last successful raw lot without calling the API, for use when Hub'Eau is down. `run_audit.source_donnees` records where the data came from.
- Quality has two layers:
  - `qualite.py` runs batch-level checks: rejection rate, unknown status, volumes.
  - `validation_gx.py` runs per-column Great Expectations checks on the clean zone, called from `qualite.py`. GX is imported lazily.
  - A critical failure stops the run before loading.
- Loading (`chargement.py`) is idempotent and atomic, all in one transaction:
  - upsert the dimensions (never deleted);
  - delete the window's facts (département + date range);
  - insert the lot;
  - check the counts before `COMMIT`, otherwise roll back.

  Re-running must give identical content. `max_active_runs=1` because SQLite allows only one writer.
- Data model (`sql/schema.sql`, docs/03): a star with `fact_mesure` (one row per analysis, key `cle_analyse`), `dim_station`, `dim_parametre`, plus `fact_prelevement` (one row per sample), `prelevement_reseau` and `run_audit`. The aggregates `agg_*` are rebuilt from `sql/agregats/*.sql`, which run in filename order. `synthese.py` holds the indicator SQL, the summary export, and a final consistency check (`ResultatsIncoherents`).

## Gotchas

- In the Hub'Eau date filters, `date_max_prelevement` must be `YYYY-MM-DDT23:59:59`. A bare date drops the last day, and a space separator is silently ignored. See `Perimetre.as_api_params` and docs/01 §4.4.
- The tests use the real 5-row sample `data_sample/exemple_reponse_api.json` and the fakes in `tests/conftest.py`: `FausseSession`, `pages_api` for pagination, and `SEUILS_ECHANTILLON` with a raised rejection threshold.
- `data/`, `logs/`, `.airflow-meta/`, `*.db`, `*.docx` and `*.pptx` are git-ignored. The course brief (`../Projet_Airflow_Qualite_Eau_Enonce.docx`) is outside the repo.
- Design rationale and answers to the brief's questions (Q1 to Q22) are in `docs/01` to `docs/04` and `notebooks/reponses_questions.ipynb`. Update them when behaviour changes.
