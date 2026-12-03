"""Tâches « vérifier la source » et « extraire en zone brute ».

La zone brute conserve les réponses de l'API telles quelles (une page par
fichier) et un manifeste. Elle n'est jamais modifiée après écriture : on peut
toujours rejouer le nettoyage sur un lot brut sans réinterroger la source.
"""

from __future__ import annotations

import json
import logging
import re
import shutil
from datetime import datetime, timezone
from pathlib import Path

import requests

from eau_potable.config import PERIMETRE, SOURCE, STOCKAGE, Perimetre, SourceConfig
from eau_potable.hubeau_client import compter, iterer_pages, nouvelle_session

log = logging.getLogger(__name__)

MANIFESTE = "manifest.json"


class SourceVide(RuntimeError):
    """L'API répond mais ne renvoie aucune ligne sur le périmètre."""


class ExtractionIncoherente(RuntimeError):
    """Le volume reçu ne correspond pas au volume annoncé par l'API."""


def identifiant_lot(perimetre: Perimetre, run_id: str) -> str:
    """Nom de dossier stable et sûr pour un lot (périmètre + exécution Airflow)."""
    run = re.sub(r"[^A-Za-z0-9_.-]", "_", run_id)
    return f"{perimetre.code_departement}_{perimetre.date_min}_{perimetre.date_max}/{run}"


def verifier_source(
    perimetre: Perimetre = PERIMETRE,
    session: requests.Session | None = None,
    **kwargs,
) -> int:
    """Échoue si la source est injoignable ou vide sur le périmètre."""
    with session or nouvelle_session() as s:
        count = compter(s, perimetre, **kwargs)
    if count == 0:
        raise SourceVide(
            f"Aucune ligne pour le département {perimetre.code_departement} entre "
            f"{perimetre.date_min} et {perimetre.date_max} (retard de publication ?)"
        )
    log.info("Source disponible : %d lignes annoncées", count)
    return count


def extraire_brut(
    run_id: str,
    perimetre: Perimetre = PERIMETRE,
    source: SourceConfig = SOURCE,
    zone_brute: Path = STOCKAGE.zone_brute,
    session: requests.Session | None = None,
    **kwargs,
) -> str:
    """Télécharge toutes les pages dans un dossier de lot ; renvoie son chemin.

    Écriture dans un dossier temporaire puis renommage : un échec en cours de
    route ne laisse jamais un lot partiel visible pour la tâche suivante.
    """
    dossier = zone_brute / identifiant_lot(perimetre, run_id)
    tmp = dossier.with_name(dossier.name + ".tmp")
    shutil.rmtree(tmp, ignore_errors=True)
    tmp.mkdir(parents=True)

    pages_meta = []
    nb_lignes = 0
    count_annonce: int | None = None
    debut = datetime.now(timezone.utc)
    with session or nouvelle_session() as s:
        for page in iterer_pages(s, perimetre, source=source, **kwargs):
            if count_annonce is None:
                count_annonce = page.count
            elif page.count != count_annonce:
                # Pagination par décalage : si la source change pendant l'extraction,
                # des lignes peuvent être sautées ou dupliquées. On recommence.
                raise ExtractionIncoherente(
                    f"count passé de {count_annonce} à {page.count} page {page.numero}"
                )
            fichier = tmp / f"page_{page.numero:04d}.json"
            fichier.write_text(json.dumps(page.data, ensure_ascii=False), encoding="utf-8")
            nb_lignes += len(page.data)
            pages_meta.append({
                "page": page.numero,
                "http_status": page.http_status,
                "nb_lignes": len(page.data),
                "fichier": fichier.name,
            })
            log.info("Page %d : %d lignes (cumul %d/%d)",
                     page.numero, len(page.data), nb_lignes, count_annonce)

    if not count_annonce:
        raise SourceVide("L'API n'a renvoyé aucune ligne pendant l'extraction")
    if nb_lignes != count_annonce:
        raise ExtractionIncoherente(
            f"{nb_lignes} lignes reçues pour {count_annonce} annoncées"
        )

    manifeste = {
        "run_id": run_id,
        "source": "api",
        "perimetre": {
            "code_departement": perimetre.code_departement,
            "date_min": perimetre.date_min.isoformat(),
            "date_max": perimetre.date_max.isoformat(),
        },
        "requete": {"url": source.url, "params": perimetre.as_api_params(),
                    "page_size": source.page_size},
        "count_annonce": count_annonce,
        "nb_lignes_recues": nb_lignes,
        "nb_pages": len(pages_meta),
        "pages": pages_meta,
        "debut_utc": debut.isoformat(timespec="seconds"),
        "fin_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }
    (tmp / MANIFESTE).write_text(json.dumps(manifeste, ensure_ascii=False, indent=2),
                                 encoding="utf-8")
    shutil.rmtree(dossier, ignore_errors=True)
    tmp.rename(dossier)
    log.info("Lot brut écrit : %s (%d lignes, %d pages)", dossier, nb_lignes, len(pages_meta))
    return str(dossier)


class AucunLotBrut(RuntimeError):
    """Mode rejeu demandé, mais aucun lot brut complet n'existe pour le périmètre."""


def dernier_lot_brut(
    perimetre: Perimetre = PERIMETRE,
    zone_brute: Path = STOCKAGE.zone_brute,
    exclure_run: str | None = None,
) -> Path:
    """Lot brut complet (manifeste présent, issu de l'API) le plus récent du périmètre."""
    dossier_perimetre = (zone_brute / identifiant_lot(perimetre, "x")).parent
    exclu = identifiant_lot(perimetre, exclure_run).split("/")[-1] if exclure_run else None
    candidats = []
    for lot in dossier_perimetre.glob("*"):
        if lot.name.endswith(".tmp") or lot.name == exclu or not (lot / MANIFESTE).exists():
            continue
        manifeste = json.loads((lot / MANIFESTE).read_text(encoding="utf-8"))
        if manifeste.get("source", "api") == "api":
            candidats.append((manifeste["fin_utc"], lot))
    if not candidats:
        raise AucunLotBrut(
            f"Aucun lot brut téléchargé pour le périmètre dans {dossier_perimetre} : "
            "lancez d'abord une exécution normale (API disponible)."
        )
    return max(candidats)[1]


def rejouer_lot_brut(
    run_id: str,
    perimetre: Perimetre = PERIMETRE,
    zone_brute: Path = STOCKAGE.zone_brute,
) -> str:
    """Copie le dernier lot brut dans le dossier de cette exécution, sans appeler l'API.

    Le manifeste copié indique la source (« rejeu ») et le lot d'origine : la
    traçabilité est conservée jusqu'à run_audit.
    """
    origine = dernier_lot_brut(perimetre, zone_brute, exclure_run=run_id)
    dossier = zone_brute / identifiant_lot(perimetre, run_id)
    tmp = dossier.with_name(dossier.name + ".tmp")
    shutil.rmtree(tmp, ignore_errors=True)
    shutil.copytree(origine, tmp)
    manifeste = json.loads((tmp / MANIFESTE).read_text(encoding="utf-8"))
    manifeste.update({
        "run_id": run_id,
        "source": "rejeu",
        "rejeu_de": manifeste["run_id"],
        "rejeu_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    })
    (tmp / MANIFESTE).write_text(json.dumps(manifeste, ensure_ascii=False, indent=2),
                                 encoding="utf-8")
    shutil.rmtree(dossier, ignore_errors=True)
    tmp.rename(dossier)
    log.warning("MODE REJEU : API non appelée, lot %s rejoué (%d lignes extraites le %s)",
                manifeste["rejeu_de"], manifeste["nb_lignes_recues"], manifeste["fin_utc"])
    return str(dossier)


def lire_lot_brut(dossier: Path) -> tuple[dict, list[dict]]:
    """Relit un lot brut : manifeste + toutes les lignes dans l'ordre des pages."""
    manifeste = json.loads((dossier / MANIFESTE).read_text(encoding="utf-8"))
    lignes: list[dict] = []
    for p in manifeste["pages"]:
        lignes.extend(json.loads((dossier / p["fichier"]).read_text(encoding="utf-8")))
    return manifeste, lignes
