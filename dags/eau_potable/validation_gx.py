"""Contrôles par colonne des Parquet nettoyés avec Great Expectations.

GX est importé dans les fonctions : il est lent à charger pour le scheduler."""

from __future__ import annotations

import os
from pathlib import Path

from eau_potable.config import SEUILS, SeuilsQualite
from eau_potable.nettoyage import FICHIERS, STATUTS, TYPES_STATION

OUTIL = "great_expectations"
CRITIQUE, AVERTISSEMENT = "critique", "avertissement"

# Référentiel des règles

COLONNES_OBLIGATOIRES_MESURE = (
    "cle_analyse", "code_prelevement", "code_station", "code_parametre", "code_lieu_analyse",
    "code_unite", "date_jour",
)
COLONNES_CONFORMITE = {  # nom court du contrôle → colonne de prelevements
    "limites_bact": "conformite_limites_bact_prelevement",
    "limites_pc": "conformite_limites_pc_prelevement",
    "references_bact": "conformite_references_bact_prelevement",
    "references_pc": "conformite_references_pc_prelevement",
}
# Valeurs possibles des colonnes de l'API (spécification + exploration, docs/01_source_donnees.md).
VALEURS_TYPE_PARAMETRE = ["N", "O"]  # quantitatif, qualitatif
VALEURS_LIEU_ANALYSE = ["T", "L"]  # terrain, laboratoire
# Conforme, Non conforme, conforme par Dérogation, Sans objet, Non renseigné (vide source).
VALEURS_CONFORMITE = ["C", "N", "D", "S", "NR"]
FORMAT_MOIS = r"^\d{4}-(?:0[1-9]|1[0-2])$"  # AAAA-MM
FORMAT_CODE_COMMUNE = r"^(?:\d{5}|2[AB]\d{3})$"  # INSEE, Corse incluse
FORMAT_CODE_NUMERIQUE = r"^\d+$"  # codes SISE et Sandre
FORMAT_CAS = r"^\d{2,7}-\d{2}-\d$"  # n° CAS


def _meta(controle: str, niveau: str = CRITIQUE) -> dict:
    """Étiquette recopiée telle quelle par GX dans le résultat de la règle."""
    return {"controle": controle, "niveau": niveau}


def _mostly(taux_max_pct: float) -> float:
    """Seuil « au plus X % de lignes en échec » → part minimale de lignes conformes."""
    return 1 - taux_max_pct / 100


def _regles_mesures(seuils: SeuilsQualite) -> list:
    from great_expectations import expectations as gxe

    return [
        gxe.ExpectTableRowCountToBeBetween(min_value=1, meta=_meta("lot_non_vide")),
        gxe.ExpectColumnValuesToBeUnique(column="cle_analyse",
                                         meta=_meta("unicite_cle_analyse")),
        *(gxe.ExpectColumnValuesToNotBeNull(column=colonne, meta=_meta(f"non_vide_{colonne}"))
          for colonne in COLONNES_OBLIGATOIRES_MESURE),
        gxe.ExpectColumnValuesToMatchRegex(column="code_parametre", regex=FORMAT_CODE_NUMERIQUE,
                                           meta=_meta("format_code_parametre")),
        gxe.ExpectColumnValuesToBeInSet(column="code_lieu_analyse",
                                        value_set=VALEURS_LIEU_ANALYSE,
                                        meta=_meta("domaine_lieu_analyse")),
        gxe.ExpectColumnValuesToBeInSet(column="statut_resultat", value_set=list(STATUTS),
                                        meta=_meta("domaine_statut_resultat")),
        gxe.ExpectColumnValuesToNotBeInSet(
            column="statut_resultat", value_set=["inconnu"],
            mostly=_mostly(seuils.taux_statut_inconnu_max_pct),
            meta=_meta("taux_resultat_non_interprete_pct")),
        gxe.ExpectColumnValuesToNotBeInSet(
            column="statut_resultat", value_set=["non_mesure"],
            mostly=_mostly(seuils.taux_non_mesure_alerte_pct),
            meta=_meta("taux_non_mesure_pct", AVERTISSEMENT)),
    ]


def _regles_prelevements() -> list:
    from great_expectations import expectations as gxe

    return [
        gxe.ExpectColumnValuesToBeUnique(column="code_prelevement",
                                         meta=_meta("unicite_code_prelevement")),
        gxe.ExpectColumnValuesToNotBeNull(column="date_prelevement",
                                          meta=_meta("non_vide_date_prelevement")),
        gxe.ExpectColumnValuesToNotBeNull(column="code_station",
                                          meta=_meta("prelevement_non_vide_code_station")),
        gxe.ExpectColumnValuesToMatchRegex(column="code_prelevement",
                                           regex=FORMAT_CODE_NUMERIQUE,
                                           meta=_meta("format_code_prelevement")),
        gxe.ExpectColumnValuesToMatchRegex(column="mois", regex=FORMAT_MOIS,
                                           meta=_meta("format_mois")),
        *(gxe.ExpectColumnValuesToBeInSet(column=colonne, value_set=VALEURS_CONFORMITE,
                                          meta=_meta(f"domaine_conformite_{nom}"))
          for nom, colonne in COLONNES_CONFORMITE.items()),
    ]


def _regles_stations() -> list:
    from great_expectations import expectations as gxe

    return [
        gxe.ExpectColumnValuesToBeUnique(column="code_station",
                                         meta=_meta("unicite_code_station")),
        gxe.ExpectColumnValuesToNotBeNull(column="code_commune",
                                          meta=_meta("station_non_vide_code_commune")),
        gxe.ExpectColumnValuesToMatchRegex(column="code_commune", regex=FORMAT_CODE_COMMUNE,
                                           meta=_meta("format_code_commune")),
        gxe.ExpectColumnValuesToBeInSet(column="type_station", value_set=list(TYPES_STATION),
                                        meta=_meta("domaine_type_station")),
    ]


def _regles_parametres() -> list:
    from great_expectations import expectations as gxe

    return [
        gxe.ExpectColumnValuesToBeUnique(column="code_parametre",
                                         meta=_meta("unicite_code_parametre")),
        gxe.ExpectColumnValuesToBeInSet(column="code_type_parametre",
                                        value_set=VALEURS_TYPE_PARAMETRE,
                                        meta=_meta("domaine_type_parametre")),
        gxe.ExpectColumnValuesToMatchRegex(column="code_parametre_cas", regex=FORMAT_CAS,
                                           meta=_meta("format_code_cas", AVERTISSEMENT)),
    ]


def _regles_prelevement_reseau() -> list:
    from great_expectations import expectations as gxe

    return [
        gxe.ExpectCompoundColumnsToBeUnique(column_list=["code_prelevement", "code_reseau"],
                                            meta=_meta("unicite_prelevement_reseau")),
        gxe.ExpectColumnValuesToBeBetween(column="debit_pct", min_value=0, max_value=100,
                                          meta=_meta("plage_debit_pct", AVERTISSEMENT)),
    ]


def construire_regles(seuils: SeuilsQualite = SEUILS) -> dict[str, list]:
    """Règles GX par jeu de la zone nettoyée (clés de FICHIERS)."""
    return {
        "mesures": _regles_mesures(seuils),
        "prelevements": _regles_prelevements(),
        "stations": _regles_stations(),
        "parametres": _regles_parametres(),
        "prelevement_reseau": _regles_prelevement_reseau(),
    }


# Exécution

def _lire_parquet(chemin: Path):
    """Parquet nettoyé → DataFrame ; les types du schéma (SCHEMAS) sont conservés."""
    import pyarrow.parquet as pq

    return pq.read_table(chemin).to_pandas()


def _mesure(resultat_regle) -> object:
    """Valeur la plus parlante pour le rapport, selon le type de règle."""
    detail = resultat_regle.result or {}
    parametres = resultat_regle.expectation_config.kwargs
    if "observed_value" in detail:  # règle de table : nombre de lignes
        return detail["observed_value"]
    if parametres.get("mostly") is not None:  # règle à tolérance : % de lignes en échec
        return round(detail.get("unexpected_percent") or 0.0, 3)
    if "value_set" in parametres:  # domaine : valeurs hors liste
        return sorted({str(v) for v in detail.get("partial_unexpected_list") or []})
    return detail.get("unexpected_count", 0)  # nombre de lignes en échec


def _vers_controle(resultat_regle) -> dict:
    """Résultat GX → dict au format de qualite.Controle (sans le champ « outil »)."""
    regle = resultat_regle.expectation_config
    return {
        "nom": regle.meta["controle"],
        "niveau": regle.meta["niveau"],
        "ok": bool(resultat_regle.success),
        "mesure": _mesure(resultat_regle),
        "attendu": f"{regle.type}({regle.kwargs.get('column', '')})",
    }


def valider_zone_nettoyee(dossier_nettoye: str | Path,
                          seuils: SeuilsQualite = SEUILS) -> list[dict]:
    """Valide chaque Parquet du lot avec ses règles ; renvoie un contrôle par règle."""
    os.environ.setdefault("GX_ANALYTICS_ENABLED", "false")  # pas de télémétrie
    import great_expectations as gx
    from great_expectations.data_context.types.base import ProgressBarsConfig

    contexte = gx.get_context(mode="ephemeral")  # en mémoire, rien d'écrit sur disque
    contexte.variables.progress_bars = ProgressBarsConfig(globally=False)  # logs lisibles

    controles = []
    for jeu, regles in construire_regles(seuils).items():
        donnees = _lire_parquet(Path(dossier_nettoye) / FICHIERS[jeu])
        batch = contexte.data_sources.pandas_default.read_dataframe(donnees)
        resultat = batch.validate(gx.ExpectationSuite(name=jeu, expectations=regles),
                                  result_format="SUMMARY")
        controles += [_vers_controle(r) for r in resultat.results]
    return controles
