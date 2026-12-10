"""Contrôles Great Expectations de la zone nettoyée (eau_potable.validation_gx)."""

import json
from pathlib import Path

import pytest

from conftest import FausseSession, pages_api
from eau_potable.extraction import extraire_brut
from eau_potable.nettoyage import ecrire_jeu, lire_jeu, nettoyer_lot
from eau_potable.qualite import ControleQualiteEchoue, controler_lot
from eau_potable.validation_gx import valider_zone_nettoyee


def preparer_lot(tmp_path, lignes, perimetre, source) -> Path:
    brut = extraire_brut("r1", perimetre, source, tmp_path / "raw",
                         session=FausseSession(pages_api(lignes, 2)))
    return Path(nettoyer_lot(brut, perimetre, tmp_path / "raw", tmp_path / "clean"))


def modifier_jeu(dossier: Path, jeu: str, colonne: str, valeur) -> None:
    """Altère la 1re ligne d'un Parquet nettoyé (simule un défaut que GX doit détecter)."""
    chemin = dossier / f"{jeu}.parquet"
    lignes = lire_jeu(chemin)
    lignes[0][colonne] = valeur
    ecrire_jeu(chemin, jeu, lignes)


def test_lot_valide_rapport_fusionne(tmp_path, lignes, perimetre, source):
    dossier = Path(controler_lot(str(preparer_lot(tmp_path, lignes, perimetre, source))))
    rapport = json.loads((dossier / "rapport_qualite.json").read_text())
    outils = {c["outil"] for c in rapport["controles"]}
    assert outils == {"python", "great_expectations"}
    assert all(c["ok"] for c in rapport["controles"])


def test_domaine_hors_liste_detecte_par_gx(tmp_path, lignes, perimetre, source):
    dossier = preparer_lot(tmp_path, lignes, perimetre, source)
    modifier_jeu(dossier, "parametres", "code_type_parametre", "X")
    domaine = next(c for c in valider_zone_nettoyee(dossier)
                   if c["nom"] == "domaine_type_parametre")
    assert not domaine["ok"]
    assert domaine["mesure"] == ["X"]


def test_format_code_commune_detecte_par_gx(tmp_path, lignes, perimetre, source):
    dossier = preparer_lot(tmp_path, lignes, perimetre, source)
    modifier_jeu(dossier, "stations", "code_commune", "3526")
    with pytest.raises(ControleQualiteEchoue, match="format_code_commune"):
        controler_lot(str(dossier))


def test_champ_obligatoire_vide_detecte_par_gx(tmp_path, lignes, perimetre, source):
    dossier = preparer_lot(tmp_path, lignes, perimetre, source)
    modifier_jeu(dossier, "mesures", "code_unite", None)
    with pytest.raises(ControleQualiteEchoue, match="non_vide_code_unite"):
        controler_lot(str(dossier))


def test_taux_inconnu_bloque_via_mostly(tmp_path, lignes, perimetre, source):
    lignes[0]["code_type_parametre"] = "N"
    lignes[0]["resultat_alphanumerique"] = "format jamais vu"
    with pytest.raises(ControleQualiteEchoue, match="taux_resultat_non_interprete_pct=20.0"):
        controler_lot(str(preparer_lot(tmp_path, lignes, perimetre, source)))


def test_non_mesure_simple_avertissement(tmp_path, lignes, perimetre, source):
    lignes[0]["code_type_parametre"] = "N"
    lignes[0]["resultat_alphanumerique"] = "N.M."
    dossier = Path(controler_lot(str(preparer_lot(tmp_path, lignes, perimetre, source))))
    rapport = json.loads((dossier / "rapport_qualite.json").read_text())
    alerte = next(c for c in rapport["controles"] if c["nom"] == "taux_non_mesure_pct")
    assert rapport["statut"] == "accepte"
    assert alerte["niveau"] == "avertissement" and not alerte["ok"]
