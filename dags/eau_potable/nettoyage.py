"""Tâche « nettoyer » : zone brute → zone nettoyée (fichiers CSV).

Transformations (justifiées dans docs/02_pipeline.md §4) :
  * normalisation des textes (espaces, chaînes vides → null) ;
  * dates typées, traitées en heure locale (le suffixe « Z » est décoratif) ;
  * interprétation du résultat texte en « statut_resultat » + valeur numérique,
    car resultat_numerique vaut 0 pour « <seuil » ET pour les qualitatifs ;
  * découpage aux trois grains : analyse, prélèvement, prélèvement × réseau ;
  * mise à l'écart (rejets) des lignes inexploitables, avec leur motif.
"""

from __future__ import annotations

import csv
import hashlib
import json
import logging
import re
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path

from eau_potable.config import PERIMETRE, STOCKAGE, Perimetre
from eau_potable.extraction import lire_lot_brut

log = logging.getLogger(__name__)

CHAMPS_CLE = ("code_prelevement", "code_parametre", "code_lieu_analyse", "code_commune")
CHAMPS_OBLIGATOIRES = CHAMPS_CLE + ("date_prelevement", "code_unite")

CHAMPS_PRELEVEMENT = (
    "code_prelevement", "code_departement", "nom_departement", "code_commune",
    "nom_commune", "nom_uge", "nom_distributeur", "nom_moa",
    "code_installation_amont", "nom_installation_amont",
    "conformite_limites_bact_prelevement", "conformite_limites_pc_prelevement",
    "conformite_references_bact_prelevement", "conformite_references_pc_prelevement",
    "conclusion_conformite_prelevement",
)
CHAMPS_ANALYSE = (
    "code_prelevement", "code_parametre", "code_parametre_se", "code_parametre_cas",
    "libelle_parametre", "code_type_parametre", "code_lieu_analyse", "code_commune",
    "reference_analyse", "resultat_alphanumerique", "resultat_numerique",
    "code_unite", "libelle_unite", "limite_qualite_parametre",
    "reference_qualite_parametre",
)

FICHIERS = {
    "analyses": "analyses.csv",
    "prelevements": "prelevements.csv",
    "prelevement_reseau": "prelevement_reseau.csv",
    "rejets": "rejets.csv",
}
COLONNES_CSV = {
    "analyses": ("cle_analyse", *CHAMPS_ANALYSE, "statut_resultat", "valeur_numerique", "seuil"),
    "prelevements": (*CHAMPS_PRELEVEMENT, "date_prelevement", "date_jour", "mois"),
    "prelevement_reseau": ("code_prelevement", "code_reseau", "nom_reseau", "debit"),
    "rejets": ("motif", "ligne_brute"),
}
COLONNES_REELLES = {"resultat_numerique", "valeur_numerique", "seuil"}
RESUME = "resume.json"

STATUTS = ("quantifie", "inferieur_seuil", "superieur_seuil", "qualitatif", "non_mesure",
           "inconnu")
_NOMBRE = re.compile(r"-?\d+(?:[.,]\d+)?")
_ESPACES = re.compile(r"\s+")


def normaliser_texte(v):
    """Supprime les espaces parasites ; une chaîne vide devient None."""
    if isinstance(v, str):
        v = _ESPACES.sub(" ", v).strip()
        return v or None
    return v


def _nombre(texte: str) -> float | None:
    return float(texte.replace(",", ".")) if _NOMBRE.fullmatch(texte) else None


def interpreter_resultat(
    alpha: str | None, numerique: float | None, type_parametre: str | None
) -> tuple[str, float | None, float | None]:
    """Renvoie (statut_resultat, valeur_numerique, seuil).

    * valeur_numerique n'est renseignée que lorsqu'elle a un sens (quantifié,
      ou borne basse d'un dénombrement saturé « >300 ») ;
    * seuil = limite de quantification « <0,020 » ou de comptage « >300 ».
    """
    if type_parametre == "O":
        return "qualitatif", None, None
    if alpha is None or alpha.upper() == "N.M.":
        return "non_mesure", None, None
    if alpha.startswith("<"):
        return "inferieur_seuil", None, _nombre(alpha[1:].strip())
    if alpha.startswith(">"):
        seuil = _nombre(alpha[1:].strip())
        return "superieur_seuil", seuil, seuil
    valeur = _nombre(alpha)
    if valeur is not None:
        return "quantifie", valeur, None
    return "inconnu", numerique, None


def cle_analyse(ligne: dict) -> str:
    brut = "|".join(str(ligne[c]) for c in CHAMPS_CLE)
    return hashlib.sha1(brut.encode("utf-8")).hexdigest()


def _motif_rejet(ligne: dict, perimetre: Perimetre) -> tuple[str | None, datetime | None]:
    manquants = [c for c in CHAMPS_OBLIGATOIRES if ligne.get(c) is None]
    if manquants:
        return f"champ_obligatoire_vide:{','.join(manquants)}", None
    if ligne.get("code_departement") != perimetre.code_departement:
        return "hors_departement", None
    try:
        quand = datetime.fromisoformat(ligne["date_prelevement"].removesuffix("Z"))
    except ValueError:
        return "date_invalide", None
    if not perimetre.date_min <= quand.date() <= perimetre.date_max:
        return "date_hors_fenetre", None
    return None, quand


def nettoyer_lignes(lignes: list[dict], perimetre: Perimetre = PERIMETRE) -> dict:
    """Transforme les lignes brutes ; renvoie les quatre jeux + un résumé."""
    analyses, rejets = [], []
    prelevements: dict[str, dict] = {}
    variantes_prelevement: dict[str, set] = defaultdict(set)
    reseaux: dict[tuple[str, str], dict] = {}
    statuts: Counter = Counter()

    for brute in lignes:
        ligne = {k: normaliser_texte(v) for k, v in brute.items()}
        motif, quand = _motif_rejet(ligne, perimetre)
        if motif:
            rejets.append({"motif": motif,
                           "ligne_brute": json.dumps(brute, ensure_ascii=False)})
            continue

        statut, valeur, seuil = interpreter_resultat(
            ligne.get("resultat_alphanumerique"),
            ligne.get("resultat_numerique"),
            ligne.get("code_type_parametre"),
        )
        statuts[statut] += 1
        analyses.append({
            "cle_analyse": cle_analyse(ligne),
            **{c: ligne.get(c) for c in CHAMPS_ANALYSE},
            "statut_resultat": statut,
            "valeur_numerique": valeur,
            "seuil": seuil,
        })

        code = ligne["code_prelevement"]
        attributs = {c: ligne.get(c) for c in CHAMPS_PRELEVEMENT}
        variantes_prelevement[code].add(json.dumps(attributs, sort_keys=True))
        prelevements.setdefault(code, {
            **attributs,
            "date_prelevement": quand.isoformat(timespec="seconds"),
            "date_jour": quand.date().isoformat(),
            "mois": quand.strftime("%Y-%m"),
        })
        for r in brute.get("reseaux") or []:
            code_reseau = normaliser_texte(r.get("code"))
            if code_reseau:
                reseaux.setdefault((code, code_reseau), {
                    "code_prelevement": code,
                    "code_reseau": code_reseau,
                    "nom_reseau": normaliser_texte(r.get("nom")),
                    "debit": normaliser_texte(r.get("debit")),
                })

    incoherents = sorted(c for c, v in variantes_prelevement.items() if len(v) > 1)
    resume = {
        "nb_lignes_brutes": len(lignes),
        "nb_analyses": len(analyses),
        "nb_prelevements": len(prelevements),
        "nb_liens_reseau": len(reseaux),
        "nb_rejets": len(rejets),
        "rejets_par_motif": dict(Counter(r["motif"] for r in rejets)),
        "statuts_resultat": {s: statuts.get(s, 0) for s in STATUTS},
        "prelevements_attributs_incoherents": incoherents[:20],
        "nb_prelevements_attributs_incoherents": len(incoherents),
    }
    return {
        "analyses": analyses,
        "prelevements": list(prelevements.values()),
        "prelevement_reseau": list(reseaux.values()),
        "rejets": rejets,
        "resume": resume,
    }


def _ecrire_csv(chemin: Path, colonnes: tuple[str, ...], lignes: list[dict]) -> None:
    """CSV UTF-8, séparateur « , » ; une valeur absente est une cellule vide."""
    with chemin.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=colonnes, extrasaction="ignore")
        w.writeheader()
        w.writerows(lignes)


def lire_csv(chemin: Path) -> list[dict]:
    """Relit un CSV de la zone nettoyée : cellule vide → None, réels typés."""
    with chemin.open(encoding="utf-8", newline="") as f:
        return [
            {k: (None if v == "" else float(v) if k in COLONNES_REELLES else v)
             for k, v in l.items()}
            for l in csv.DictReader(f)
        ]


def nettoyer_lot(
    dossier_brut: str,
    perimetre: Perimetre = PERIMETRE,
    zone_brute: Path = STOCKAGE.zone_brute,
    zone_nettoyee: Path = STOCKAGE.zone_nettoyee,
) -> str:
    """Nettoie un lot brut et l'écrit en zone nettoyée ; renvoie le dossier produit."""
    source = Path(dossier_brut)
    manifeste, lignes = lire_lot_brut(source)
    resultat = nettoyer_lignes(lignes, perimetre)

    cible = zone_nettoyee / source.relative_to(zone_brute)
    cible.mkdir(parents=True, exist_ok=True)
    for jeu, fichier in FICHIERS.items():
        _ecrire_csv(cible / fichier, COLONNES_CSV[jeu], resultat[jeu])
    resume = {**resultat["resume"], "run_id": manifeste["run_id"],
              "count_annonce": manifeste["count_annonce"], "lot_brut": str(source)}
    (cible / RESUME).write_text(json.dumps(resume, ensure_ascii=False, indent=2),
                                encoding="utf-8")
    log.info("Lot nettoyé : %d analyses, %d prélèvements, %d rejets",
             resume["nb_analyses"], resume["nb_prelevements"], resume["nb_rejets"])
    return str(cible)
