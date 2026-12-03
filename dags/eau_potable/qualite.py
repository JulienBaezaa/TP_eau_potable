"""Tâche « contrôler la qualité » : bloque le chargement si le lot est douteux.

Deux niveaux :
  * critique : le lot n'est PAS chargé, la tâche échoue (la base garde
    l'état précédent, qui reste cohérent) ;
  * avertissement : consigné dans le rapport, sans bloquer.
Le rapport est écrit en zone nettoyée (rapport_qualite.json) dans les deux cas.
"""

from __future__ import annotations

import json
import logging
from collections import Counter
from dataclasses import asdict, dataclass
from pathlib import Path

from eau_potable.config import SEUILS, SeuilsQualite
from eau_potable.nettoyage import FICHIERS, RESUME, lire_csv

log = logging.getLogger(__name__)

RAPPORT = "rapport_qualite.json"
CRITIQUE, AVERTISSEMENT = "critique", "avertissement"

VALEURS_CONFORMITE = {"C", "N", "D", "S", None}
CHAMPS_CONFORMITE = (
    "conformite_limites_bact_prelevement", "conformite_limites_pc_prelevement",
    "conformite_references_bact_prelevement", "conformite_references_pc_prelevement",
)


class ControleQualiteEchoue(RuntimeError):
    """Au moins un contrôle critique a échoué."""


@dataclass(frozen=True)
class Controle:
    nom: str
    niveau: str
    ok: bool
    mesure: object
    attendu: str


def _pct(n: int, total: int) -> float:
    return round(100 * n / total, 3) if total else 0.0


def evaluer(
    resume: dict, analyses: list[dict], prelevements: list[dict],
    seuils: SeuilsQualite = SEUILS,
) -> list[Controle]:
    nb = resume["nb_analyses"]
    statuts = resume["statuts_resultat"]
    doublons = sum(n - 1 for n in Counter(a["cle_analyse"] for a in analyses).values() if n > 1)
    conformites_inconnues = sorted({
        str(p[c]) for p in prelevements for c in CHAMPS_CONFORMITE
        if p[c] not in VALEURS_CONFORMITE
    })
    types_inconnus = sorted({str(a["code_type_parametre"]) for a in analyses} - {"N", "O"})
    lieux_inconnus = sorted({str(a["code_lieu_analyse"]) for a in analyses} - {"T", "L"})
    taux_rejet = _pct(resume["nb_rejets"], resume["nb_lignes_brutes"])
    taux_inconnu = _pct(statuts["inconnu"], nb)
    taux_non_mesure = _pct(statuts["non_mesure"], nb)

    return [
        Controle("lot_non_vide", CRITIQUE, nb > 0, nb, "> 0 analyse"),
        Controle("volume_egal_count_api", CRITIQUE,
                 resume["nb_lignes_brutes"] == resume["count_annonce"],
                 resume["nb_lignes_brutes"], f"= {resume['count_annonce']}"),
        Controle("coherence_brut_transforme_rejete", CRITIQUE,
                 resume["nb_lignes_brutes"] == nb + resume["nb_rejets"],
                 f"{nb} + {resume['nb_rejets']}", f"= {resume['nb_lignes_brutes']}"),
        Controle("taux_rejet_pct", CRITIQUE, taux_rejet <= seuils.taux_rejet_max_pct,
                 taux_rejet, f"<= {seuils.taux_rejet_max_pct}"),
        Controle("unicite_cle_analyse", CRITIQUE, doublons == 0, doublons, "0 doublon"),
        Controle("domaine_conformite", CRITIQUE, not conformites_inconnues,
                 conformites_inconnues, "valeurs dans {C, N, D, S, vide}"),
        Controle("attributs_prelevement_constants", CRITIQUE,
                 resume["nb_prelevements_attributs_incoherents"] == 0,
                 resume["nb_prelevements_attributs_incoherents"],
                 "0 prélèvement aux attributs divergents"),
        Controle("domaine_type_parametre", CRITIQUE, not types_inconnus, types_inconnus,
                 "valeurs dans {N, O}"),
        Controle("domaine_lieu_analyse", CRITIQUE, not lieux_inconnus, lieux_inconnus,
                 "valeurs dans {T, L}"),
        Controle("taux_resultat_non_interprete_pct", CRITIQUE,
                 taux_inconnu <= seuils.taux_statut_inconnu_max_pct, taux_inconnu,
                 f"<= {seuils.taux_statut_inconnu_max_pct}"),
        Controle("taux_non_mesure_pct", AVERTISSEMENT,
                 taux_non_mesure <= seuils.taux_non_mesure_alerte_pct, taux_non_mesure,
                 f"<= {seuils.taux_non_mesure_alerte_pct}"),
    ]


def controler_lot(dossier_nettoye: str, seuils: SeuilsQualite = SEUILS) -> str:
    """Évalue le lot, écrit le rapport et échoue si un contrôle critique échoue."""
    dossier = Path(dossier_nettoye)
    resume = json.loads((dossier / RESUME).read_text(encoding="utf-8"))
    controles = evaluer(
        resume,
        lire_csv(dossier / FICHIERS["analyses"]),
        lire_csv(dossier / FICHIERS["prelevements"]),
        seuils,
    )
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
        log.log(logging.INFO if c.ok else logging.WARNING, "%-35s %-13s ok=%s mesure=%s (%s)",
                c.nom, c.niveau, c.ok, c.mesure, c.attendu)
    for c in alertes:
        log.warning("Avertissement qualité : %s = %s (attendu %s)", c.nom, c.mesure, c.attendu)
    if echecs:
        raise ControleQualiteEchoue(
            "Lot rejeté, contrôles critiques en échec : "
            + ", ".join(f"{c.nom}={c.mesure}" for c in echecs)
        )
    return str(dossier)
