"""Tâche « contrôler la qualité » : bloque le chargement si le lot est douteux.

Deux moteurs, un seul rapport (rapport_qualite.json) :
  * Python (ce module) : contrôles de volumes et de cohérence ENTRE fichiers
    (count API, brut = transformé + rejeté, taux de rejet, doublons conflictuels,
    attributs de prélèvement),
    qui ne portent pas sur les colonnes d'une table ;
  * Great Expectations (validation_gx) : contrôles PAR COLONNE des Parquet nettoyés
    (unicité, valeurs non nulles, domaines de valeurs, taux via « mostly »).

Deux niveaux :
  * critique : le lot n'est PAS chargé, la tâche échoue (la base garde
    l'état précédent, qui reste cohérent) ;
  * avertissement : consigné dans le rapport, sans bloquer.
Le rapport est écrit en zone nettoyée dans les deux cas.
"""

from __future__ import annotations

import json
import logging
from dataclasses import asdict, dataclass
from pathlib import Path

from eau_potable import validation_gx
from eau_potable.config import SEUILS, SeuilsQualite
from eau_potable.nettoyage import RESUME

log = logging.getLogger(__name__)

RAPPORT = "rapport_qualite.json"
CRITIQUE, AVERTISSEMENT = "critique", "avertissement"


class ControleQualiteEchoue(RuntimeError):
    """Au moins un contrôle critique a échoué."""


@dataclass(frozen=True)
class Controle:
    nom: str
    niveau: str
    ok: bool
    mesure: object
    attendu: str
    outil: str = "python"


def _pct(n: int, total: int) -> float:
    return round(100 * n / total, 3) if total else 0.0


def evaluer(resume: dict, seuils: SeuilsQualite = SEUILS) -> list[Controle]:
    """Contrôles de volumes et de cohérence, calculés sur resume.json."""
    nb = resume["nb_analyses"]
    # Une copie exacte écartée ne fait perdre aucune information : elle est tracée dans les
    # rejets mais ne compte pas comme ligne inexploitable.
    doublons_exacts = resume.get("nb_doublons_exacts", 0)
    conflictuels = resume.get("nb_doublons_conflictuels", 0)
    taux_rejet = _pct(resume["nb_rejets"] - doublons_exacts, resume["nb_lignes_brutes"])
    return [
        Controle("volume_egal_count_api", CRITIQUE,
                 resume["nb_lignes_brutes"] == resume["count_annonce"],
                 resume["nb_lignes_brutes"], f"= {resume['count_annonce']}"),
        Controle("coherence_brut_transforme_rejete", CRITIQUE,
                 resume["nb_lignes_brutes"] == nb + resume["nb_rejets"],
                 f"{nb} + {resume['nb_rejets']}", f"= {resume['nb_lignes_brutes']}"),
        Controle("taux_rejet_pct", CRITIQUE, taux_rejet <= seuils.taux_rejet_max_pct,
                 taux_rejet, f"<= {seuils.taux_rejet_max_pct} (hors doublons exacts)"),
        Controle("doublons_conflictuels", CRITIQUE, conflictuels == 0, conflictuels,
                 "0 clé d'analyse portée par des lignes aux valeurs différentes"),
        Controle("doublons_exacts", AVERTISSEMENT, doublons_exacts == 0, doublons_exacts,
                 "0 copie exacte (sinon la pagination a relu des lignes)"),
        Controle("attributs_prelevement_constants", CRITIQUE,
                 resume["nb_prelevements_attributs_incoherents"] == 0,
                 resume["nb_prelevements_attributs_incoherents"],
                 "0 prélèvement aux attributs divergents"),
        # Dimensions : la dernière version connue est retenue ; un changement (UGE, exploitant,
        # libellé…) est plausible dans le temps, donc signalé sans bloquer.
        Controle("attributs_station_stables", AVERTISSEMENT,
                 resume.get("nb_stations_attributs_variables", 0) == 0,
                 resume.get("nb_stations_attributs_variables", 0),
                 "0 station aux attributs variables (hors nom de l'UDI)"),
        Controle("attributs_parametre_stables", AVERTISSEMENT,
                 resume.get("nb_parametres_attributs_variables", 0) == 0,
                 resume.get("nb_parametres_attributs_variables", 0),
                 "0 paramètre aux attributs variables"),
    ]


def controler_lot(dossier_nettoye: str, seuils: SeuilsQualite = SEUILS) -> str:
    """Évalue le lot, écrit le rapport et échoue si un contrôle critique échoue."""
    dossier = Path(dossier_nettoye)
    resume = json.loads((dossier / RESUME).read_text(encoding="utf-8"))
    controles = evaluer(resume, seuils) + [
        Controle(**c, outil=validation_gx.OUTIL)
        for c in validation_gx.valider_zone_nettoyee(dossier, seuils)
    ]
    echecs = [c for c in controles if not c.ok and c.niveau == CRITIQUE]
    alertes = [c for c in controles if not c.ok and c.niveau == AVERTISSEMENT]
    rapport = {
        "run_id": resume["run_id"],
        "statut": "rejete" if echecs else "accepte",
        "controles": [asdict(c) for c in controles],
    }
    (dossier / RAPPORT).write_text(json.dumps(rapport, ensure_ascii=False, indent=2),
                                   encoding="utf-8")
    for c in controles:
        log.log(logging.INFO if c.ok else logging.WARNING, "%-35s %-13s %-18s ok=%s mesure=%s (%s)",
                c.nom, c.niveau, c.outil, c.ok, c.mesure, c.attendu)
    for c in alertes:
        log.warning("Avertissement qualité : %s = %s (attendu %s)", c.nom, c.mesure, c.attendu)
    if echecs:
        raise ControleQualiteEchoue(
            "Lot rejeté, contrôles critiques en échec : "
            + ", ".join(f"{c.nom}={c.mesure}" for c in echecs)
        )
    return str(dossier)
