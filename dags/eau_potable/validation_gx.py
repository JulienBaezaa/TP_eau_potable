"""Contrôles par colonne de la zone nettoyée avec Great Expectations (GX Core 1.x).

Branché dans la tâche « controler_qualite », entre « nettoyer » et « charger_sqlite » :
  * Data Source pandas + Data Asset DataFrame : on valide les CSV nettoyés en mémoire ;
  * une Expectation Suite par fichier et par niveau (critique / avertissement) ;
  * un Validation Definition par couple (fichier, suite), regroupés dans un Checkpoint ;
  * l'action UpdateDataDocsAction écrit un rapport HTML dans <lot>/data_docs/.

Chaque Expectation porte dans son « meta » le nom du contrôle du projet et son niveau :
le résultat GX est traduit en objets Controle, fusionnés avec les contrôles Python
(volumes, cohérence entre fichiers) dans rapport_qualite.json.

Le contexte GX est « éphémère » : rien n'est persisté hors du dossier du lot, chaque
exécution reconstruit les suites à partir du code (versionné avec le DAG).
"""

from __future__ import annotations

import logging
import os
from pathlib import Path

from eau_potable.config import SEUILS, SeuilsQualite
from eau_potable.nettoyage import FICHIERS, STATUTS

log = logging.getLogger(__name__)

CRITIQUE, AVERTISSEMENT = "critique", "avertissement"
OUTIL = "great_expectations"
DOSSIER_DATA_DOCS = "data_docs"

CHAMPS_CONFORMITE = (
    "conformite_limites_bact_prelevement", "conformite_limites_pc_prelevement",
    "conformite_references_bact_prelevement", "conformite_references_pc_prelevement",
)
CHAMPS_OBLIGATOIRES_ANALYSE = (
    "cle_analyse", "code_prelevement", "code_parametre", "code_lieu_analyse",
    "code_commune", "code_unite",
)


def _meta(controle: str, niveau: str = CRITIQUE) -> dict:
    return {"controle": controle, "niveau": niveau}


def construire_suites(seuils: SeuilsQualite = SEUILS) -> dict[str, list]:
    """Expectations par suite. Clé = « <jeu>__<niveau> » (jeu ∈ FICHIERS)."""
    import great_expectations as gx

    E = gx.expectations
    return {
        "analyses__critique": [
            E.ExpectTableRowCountToBeBetween(min_value=1, meta=_meta("lot_non_vide")),
            E.ExpectColumnValuesToBeUnique(column="cle_analyse",
                                           meta=_meta("unicite_cle_analyse")),
            *(E.ExpectColumnValuesToNotBeNull(column=c, meta=_meta("champs_obligatoires_analyse"))
              for c in CHAMPS_OBLIGATOIRES_ANALYSE),
            E.ExpectColumnValuesToBeInSet(column="code_type_parametre", value_set=["N", "O"],
                                          meta=_meta("domaine_type_parametre")),
            E.ExpectColumnValuesToBeInSet(column="code_lieu_analyse", value_set=["T", "L"],
                                          meta=_meta("domaine_lieu_analyse")),
            E.ExpectColumnValuesToBeInSet(column="statut_resultat", value_set=list(STATUTS),
                                          meta=_meta("domaine_statut_resultat")),
            # mostly = part minimale de lignes conformes : ≤ 0,5 % de « inconnu » ⇔ mostly 0,995.
            E.ExpectColumnValuesToNotBeInSet(
                column="statut_resultat", value_set=["inconnu"],
                mostly=1 - seuils.taux_statut_inconnu_max_pct / 100,
                meta=_meta("taux_resultat_non_interprete_pct")),
        ],
        "analyses__avertissement": [
            E.ExpectColumnValuesToNotBeInSet(
                column="statut_resultat", value_set=["non_mesure"],
                mostly=1 - seuils.taux_non_mesure_alerte_pct / 100,
                meta=_meta("taux_non_mesure_pct", AVERTISSEMENT)),
        ],
        "prelevements__critique": [
            E.ExpectColumnValuesToBeUnique(column="code_prelevement",
                                           meta=_meta("unicite_code_prelevement")),
            E.ExpectColumnValuesToNotBeNull(column="date_prelevement",
                                            meta=_meta("date_prelevement_renseignee")),
            E.ExpectColumnValuesToMatchRegex(column="mois", regex=r"^\d{4}-(?:0[1-9]|1[0-2])$",
                                             meta=_meta("format_mois")),
            # Valeurs vides ignorées par GX (conformité non évaluée = autorisé).
            *(E.ExpectColumnValuesToBeInSet(column=c, value_set=["C", "N", "D", "S"],
                                            meta=_meta("domaine_conformite"))
              for c in CHAMPS_CONFORMITE),
        ],
    }


def _lire_csv_pandas(chemin: Path):
    import pandas as pd

    # Tout en texte ; seule la cellule vide est une valeur manquante (« NA » reste du texte).
    return pd.read_csv(chemin, dtype=str, keep_default_na=False, na_values=[""])


def _mesure(config, resultat: dict):
    """Valeur lisible dans le rapport, selon le type d'Expectation."""
    if "observed_value" in resultat:
        return resultat["observed_value"]
    if config.kwargs.get("mostly") is not None:
        return round(resultat.get("unexpected_percent") or 0.0, 3)
    if config.type == "expect_column_values_to_be_in_set":
        return sorted({str(v) for v in resultat.get("partial_unexpected_list") or []})
    return resultat.get("unexpected_count", 0)


def _attendu(config) -> str:
    kw = config.kwargs
    texte = config.type
    if kw.get("column"):
        texte += f"({kw['column']})"
    if kw.get("value_set") is not None:
        texte += f" {sorted(kw['value_set'])}"
    if kw.get("mostly") is not None:
        texte += f" mostly={kw['mostly']:.4g}"
    return texte


def valider_zone_nettoyee(dossier_nettoye: str | Path, seuils: SeuilsQualite = SEUILS) -> dict:
    """Exécute le Checkpoint GX sur le lot ; renvoie succès, contrôles et chemin des Data Docs.

    Plusieurs Expectations peuvent porter le même contrôle (ex. domaine_conformite sur
    4 colonnes) : elles sont fusionnées, le contrôle est OK si toutes réussissent.
    """
    # Pas de télémétrie GX depuis un worker Airflow ; import tardif (coûteux) pour ne pas
    # ralentir l'analyse du DAG par le scheduler.
    os.environ.setdefault("GX_ANALYTICS_ENABLED", "false")
    import great_expectations as gx
    from great_expectations.data_context.types.base import ProgressBarsConfig

    dossier = Path(dossier_nettoye)
    docs = dossier / DOSSIER_DATA_DOCS

    ctx = gx.get_context(mode="ephemeral")
    ctx.variables.progress_bars = ProgressBarsConfig(globally=False)
    ctx.add_data_docs_site(site_name="lot", site_config={
        "class_name": "SiteBuilder",
        "store_backend": {"class_name": "TupleFilesystemStoreBackend",
                          "base_directory": str(docs.resolve())},
        "site_index_builder": {"class_name": "DefaultSiteIndexBuilder"},
    })
    source = ctx.data_sources.add_pandas("zone_nettoyee")

    # Un Checkpoint par fichier : un DataFrame = un batch, validé par ses suites
    # (critique + avertissement), puis Data Docs mises à jour par l'action.
    par_jeu: dict[str, list] = {}
    for nom_suite, expectations in construire_suites(seuils).items():
        par_jeu.setdefault(nom_suite.split("__")[0], []).append((nom_suite, expectations))

    controles: dict[str, dict] = {}
    for jeu, suites in par_jeu.items():
        batch_def = source.add_dataframe_asset(jeu).add_batch_definition_whole_dataframe(jeu)
        definitions = []
        for nom_suite, expectations in suites:
            suite = ctx.suites.add(gx.ExpectationSuite(name=nom_suite))
            for e in expectations:
                suite.add_expectation(e)
            definitions.append(ctx.validation_definitions.add(
                gx.ValidationDefinition(name=nom_suite, data=batch_def, suite=suite)))
        checkpoint = ctx.checkpoints.add(gx.Checkpoint(
            name=f"checkpoint_{jeu}", validation_definitions=definitions,
            actions=[gx.checkpoint.UpdateDataDocsAction(name="data_docs", site_names=["lot"])],
            result_format={"result_format": "SUMMARY"},
        ))
        df = _lire_csv_pandas(dossier / FICHIERS[jeu])
        resultat = checkpoint.run(batch_parameters={"dataframe": df})
        for validation in resultat.run_results.values():
            for r in validation.results:
                cfg = r.expectation_config
                nom, niveau = cfg.meta["controle"], cfg.meta["niveau"]
                c = controles.setdefault(nom, {"nom": nom, "niveau": niveau, "ok": True,
                                               "mesure": [], "attendu": []})
                c["ok"] = c["ok"] and bool(r.success)
                c["mesure"].append(_mesure(cfg, r.result or {}))
                c["attendu"].append(_attendu(cfg))

    for c in controles.values():
        c["mesure"] = _fusionner_mesures(c["mesure"])
        c["attendu"] = " ; ".join(dict.fromkeys(c["attendu"]))
    log.info("Great Expectations : %d contrôles, Data Docs dans %s", len(controles), docs)
    return {
        "succes": all(c["ok"] for c in controles.values() if c["niveau"] == CRITIQUE),
        "controles": list(controles.values()),
        "data_docs": str(docs / "index.html"),
    }


def _fusionner_mesures(mesures: list):
    if len(mesures) == 1:
        return mesures[0]
    if all(isinstance(m, list) for m in mesures):
        return sorted({v for m in mesures for v in m})
    if all(isinstance(m, (int, float)) for m in mesures):
        return sum(mesures)
    return mesures
