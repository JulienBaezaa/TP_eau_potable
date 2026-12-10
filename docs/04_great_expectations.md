# Great Expectations : mise en place

GX Core 1.x · `validation_gx.py` · appelé par `qualite.controler_lot`

## Où

```
bronze ──nettoyer──▶ silver ──[controler_qualite : Python + GX]──▶ gold (SQLite)
```

- Quality gate : décide si le lot est chargé
- Fail fast : bloque avant SQLite, la base reste cohérente
- Silver : Parquet typés → règles métier
- Pas de nouvelle tâche : DAG, chargement et `run_audit` inchangés

## Vocabulaire GX

| Mot-clé | Dans le projet |
|---|---|
| Data Context éphémère | `get_context(mode="ephemeral")`, en mémoire |
| `pandas_default.read_dataframe` | Parquet relu → Batch |
| Expectation | 1 règle déclarative = 1 contrôle |
| Expectation Suite | 1 par fichier : `mesures`, `prelevements`, `stations`, `parametres`, `prelevement_reseau` |
| `batch.validate(suite)` | Exécute les règles → résultats |
| `mostly` | Tolérance : seuil en % → `1 − seuil/100` |
| `meta` | Nom du contrôle et niveau (critique / avertissement) |
| `result_format="SUMMARY"` | Compteurs, %, exemples de valeurs fausses |

## Répartition

GX = par colonne · Python = entre plusieurs sources

| GX | Python |
|---|---|
| `lot_non_vide` (row count) | `volume_egal_count_api` |
| `unicite_cle_analyse`, `unicite_code_prelevement` | `coherence_brut_transforme_rejete` |
| | `doublons_conflictuels`, `doublons_exacts` |
| `non_vide_<colonne>` (not null) | `taux_rejet_pct` |
| `domaine_*` (in set) | `attributs_prelevement_constants` |
| `unicite_code_station`, `unicite_code_parametre` | `attributs_station_stables`, `attributs_parametre_stables` |
| `format_mois`, `format_code_*` (regex) | `valeurs_hors_bornes`, `taux_valeurs_atypiques_pct` |
| | `coherence_geographique`, `commune_code_nom_unique` |
| `unicite_prelevement_reseau` (clé composée) | |
| `plage_debit_pct` (0 à 100) → avertissement | |
| `taux_resultat_non_interprete_pct` (`mostly=0.995`) | |
| `taux_non_mesure_pct` → avertissement (`mostly=0.99`) | |

## Déroulé

1. Import tardif de GX dans la tâche (le scheduler analyse le DAG souvent)
2. Télémétrie off : `GX_ANALYTICS_ENABLED=false`
3. Suites construites depuis `SeuilsQualite` (variables `EAU_*`)
4. Pour chaque Parquet : `read_dataframe` → `validate` → résultats
5. Fusion Python + GX → `rapport_qualite.json` (champ `outil`)
6. Critique KO → `ControleQualiteEchoue` → pas de chargement · avertissement → consigné seulement

## Installation

- `requirements.txt` : `great_expectations>=1.5,<2` (version majeure figée), `pyarrow` pour lire le Parquet
- `docker-compose.yml` : `_PIP_ADDITIONAL_REQUIREMENTS` + `GX_ANALYTICS_ENABLED`

## Tests (`test_validation_gx.py`)

- Lot valide → rapport avec les 2 outils
- Valeur hors domaine → KO
- Champ obligatoire vide → lot bloqué
- 20 % `inconnu` → bloqué (`mostly`)
- 20 % `N.M.` → avertissement, lot accepté

## Choix

- API minimale : pas de Data Source / Asset / Checkpoint → pas de Data Docs (HTML)
- 1 Expectation = 1 contrôle : pas de fusion, rapport précis
- Suites dans le code : versionnées avec le DAG
- Unicité : GX compte toutes les occurrences (1 doublon = 2)
- Pistes : Checkpoint + Data Docs (rapport HTML), GX sur SQLite, Expectations de distribution
