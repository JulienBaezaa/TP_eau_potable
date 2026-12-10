"""Écrit une ligne run_audit par exécution, même si une tâche amont a échoué.

Les volumes sont relus dans les fichiers du lot (manifeste, résumé, rapport, chargement)."""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from pathlib import Path

from eau_potable.chargement import BILAN_CHARGEMENT, connecter
from eau_potable.config import PERIMETRE, STOCKAGE, Perimetre
from eau_potable.extraction import MANIFESTE, identifiant_lot
from eau_potable.nettoyage import RESUME
from eau_potable.qualite import RAPPORT

log = logging.getLogger(__name__)

COLONNES = (
    "run_id", "debut_utc", "fin_utc", "code_departement", "date_min", "date_max", "statut",
    "source_donnees", "tache_en_echec", "statut_qualite", "controles_en_echec",
    "nb_lignes_annoncees", "nb_lignes_extraites", "nb_lignes_transformees", "nb_lignes_rejetees",
    "nb_lignes_chargees", "etats_taches",
)


class ExecutionEnEchec(RuntimeError):
    """Une tâche amont a échoué : l'audit est écrit, puis l'exécution est marquée en échec."""


def _lire(chemin: Path) -> dict | None:
    return json.loads(chemin.read_text(encoding="utf-8")) if chemin.exists() else None


# Fichier du lot → tâche qui l'écrit, et états de cette tâche où il est à jour. Un fichier
# n'est relu que si sa tâche a tourné pendant cette tentative : après un « Clear », un
# fichier laissé par la tentative précédente ne doit pas être compté. Le rapport qualité est
# écrit avant que controler_qualite échoue ; les autres fichiers, en fin de tâche réussie.
PRODUCTEURS = {
    MANIFESTE: ("extraire_brut", {"success"}),
    RESUME: ("nettoyer", {"success"}),
    RAPPORT: ("controler_qualite", {"success", "failed"}),
    BILAN_CHARGEMENT: ("charger_sqlite", {"success"}),
}


def _lire_si_produit(dossier: Path, fichier: str, etats_taches: dict[str, str | None]) -> dict:
    tache, etats_valides = PRODUCTEURS[fichier]
    if etats_taches.get(tache) not in etats_valides:
        return {}
    return _lire(dossier / fichier) or {}


def construire_audit(
    run_id: str,
    etats_taches: dict[str, str | None],
    ordre_taches: list[str],
    debut_utc: str | None = None,
    perimetre: Perimetre = PERIMETRE,
    zone_brute: Path = STOCKAGE.zone_brute,
    zone_nettoyee: Path = STOCKAGE.zone_nettoyee,
) -> dict:
    lot = identifiant_lot(perimetre, run_id)
    manifeste = _lire_si_produit(zone_brute / lot, MANIFESTE, etats_taches)
    resume = _lire_si_produit(zone_nettoyee / lot, RESUME, etats_taches)
    rapport = _lire_si_produit(zone_nettoyee / lot, RAPPORT, etats_taches)
    bilan = _lire_si_produit(zone_nettoyee / lot, BILAN_CHARGEMENT, etats_taches)

    en_echec = [t for t in ordre_taches if etats_taches.get(t) != "success"]
    premiere_erreur = next(
        (t for t in ordre_taches if etats_taches.get(t) == "failed"),
        en_echec[0] if en_echec else None,
    )
    controles_ko = [c["nom"] for c in rapport.get("controles", [])
                    if not c["ok"] and c["niveau"] == "critique"]
    return {
        "run_id": run_id,
        "debut_utc": debut_utc,
        "fin_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "code_departement": perimetre.code_departement,
        "date_min": perimetre.date_min.isoformat(),
        "date_max": perimetre.date_max.isoformat(),
        "statut": "echec" if en_echec else "succes",
        "source_donnees": (
            None if not manifeste
            else f"rejeu:{manifeste['rejeu_de']}" if manifeste.get("source") == "rejeu"
            else "api"
        ),
        "tache_en_echec": premiere_erreur,
        "statut_qualite": rapport.get("statut"),
        "controles_en_echec": ", ".join(controles_ko) or None,
        "nb_lignes_annoncees": manifeste.get("count_annonce"),
        "nb_lignes_extraites": manifeste.get("nb_lignes_recues"),
        "nb_lignes_transformees": resume.get("nb_analyses"),
        "nb_lignes_rejetees": resume.get("nb_rejets"),
        "nb_lignes_chargees": bilan.get("nb_analyses"),
        "etats_taches": json.dumps({t: etats_taches.get(t) for t in ordre_taches}),
    }


def enregistrer_audit(audit: dict, base: Path = STOCKAGE.base_sqlite) -> dict:
    """Écrit (ou réécrit si la même exécution est relancée) la ligne run_audit."""
    maj = ", ".join(f"{c} = excluded.{c}" for c in COLONNES if c != "run_id")
    conn = connecter(base)
    try:
        with conn:
            conn.execute("BEGIN")
            conn.execute(
                f"INSERT INTO run_audit ({', '.join(COLONNES)}) "
                f"VALUES ({', '.join('?' * len(COLONNES))}) "
                f"ON CONFLICT (run_id) DO UPDATE SET {maj}",
                [audit[c] for c in COLONNES],
            )
    finally:
        conn.close()
    log.info("run_audit : %s", {k: v for k, v in audit.items() if k != "etats_taches"})
    if audit["statut"] == "echec":
        raise ExecutionEnEchec(
            f"Exécution {audit['run_id']} en échec à la tâche « {audit['tache_en_echec']} »"
            + (f" (contrôles : {audit['controles_en_echec']})"
               if audit["controles_en_echec"] else "")
        )
    return audit
