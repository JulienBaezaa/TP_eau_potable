import json
import sqlite3
from datetime import date, datetime
from pathlib import Path

import pytest

from conftest import SEUILS_ECHANTILLON, FausseSession, pages_api
from eau_potable.agregats import construire_agregats
from eau_potable.chargement import charger_lot
from eau_potable.extraction import extraire_brut
from eau_potable.nettoyage import lire_jeu, nettoyer_lot
from eau_potable.qualite import ControleQualiteEchoue, controler_lot


def preparer_lot(tmp_path, lignes, perimetre, source, run_id="r1") -> str:
    brut = extraire_brut(run_id, perimetre, source, tmp_path / "raw",
                         session=FausseSession(pages_api(lignes, 2)))
    return nettoyer_lot(brut, perimetre, tmp_path / "raw", tmp_path / "clean")


def compter(base: Path, table: str) -> int:
    with sqlite3.connect(base) as c:
        return c.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]


def test_zone_nettoyee_en_parquet_types_conserves(tmp_path, lignes, perimetre, source):
    dossier = Path(preparer_lot(tmp_path, lignes, perimetre, source))
    analyses = lire_jeu(dossier / "mesures.parquet")
    prelevements = lire_jeu(dossier / "prelevements.parquet")
    assert all(isinstance(p["date_prelevement"], datetime) for p in prelevements)
    assert all(type(p["date_jour"]) is date for p in prelevements)
    assert len(analyses) == len(lignes)
    quantifies = [a for a in analyses if a["statut_resultat"] == "quantifie"]
    assert quantifies and all(isinstance(a["valeur_numerique"], float) for a in quantifies)
    assert all(a["valeur_numerique"] is None for a in analyses
               if a["statut_resultat"] in ("inferieur_seuil", "qualitatif"))


def test_lot_valide_accepte(tmp_path, lignes, perimetre, source):
    dossier = controler_lot(preparer_lot(tmp_path, lignes, perimetre, source))
    rapport = json.loads((Path(dossier) / "rapport_qualite.json").read_text())
    assert rapport["statut"] == "accepte"


def test_doublon_exact_ecarte_sans_bloquer(tmp_path, lignes, perimetre, source):
    lignes.append(dict(lignes[0]))
    base = tmp_path / "db.sqlite"
    dossier = controler_lot(preparer_lot(tmp_path, lignes, perimetre, source))
    rapport = json.loads((Path(dossier) / "rapport_qualite.json").read_text())
    alerte = next(c for c in rapport["controles"] if c["nom"] == "doublons_exacts")
    assert rapport["statut"] == "accepte" and alerte["mesure"] == 1 and not alerte["ok"]
    charger_lot(dossier, perimetre, base)
    assert compter(base, "fact_mesure") == len(lignes) - 1
    with sqlite3.connect(base) as c:
        assert c.execute("SELECT motif FROM rejets").fetchall() == [("doublon_exact",)]


def test_doublon_conflictuel_bloque_le_lot(tmp_path, lignes, perimetre, source):
    lignes.append({**lignes[0], "resultat_alphanumerique": "999"})
    with pytest.raises(ControleQualiteEchoue, match="doublons_conflictuels=1"):
        controler_lot(preparer_lot(tmp_path, lignes, perimetre, source))


def test_valeur_de_conformite_inconnue_bloque_le_lot(tmp_path, lignes, perimetre, source):
    for l in lignes:
        l["conformite_limites_bact_prelevement"] = "X"
    with pytest.raises(ControleQualiteEchoue, match="domaine_conformite"):
        controler_lot(preparer_lot(tmp_path, lignes, perimetre, source))


def test_valeur_physiquement_impossible_bloque_le_lot(tmp_path, lignes, perimetre, source):
    lignes[0]["resultat_alphanumerique"] = "-7,3"
    with pytest.raises(ControleQualiteEchoue, match="valeurs_hors_bornes=1"):
        controler_lot(preparer_lot(tmp_path, lignes, perimetre, source), SEUILS_ECHANTILLON)


def test_conformite_non_renseignee_chargee_hors_taux(tmp_path, lignes, perimetre, source):
    for l in lignes:
        l["conformite_limites_pc_prelevement"] = None
    base = tmp_path / "db.sqlite"
    charger_lot(controler_lot(preparer_lot(tmp_path, lignes, perimetre, source)), perimetre, base)
    with sqlite3.connect(base) as c:
        assert c.execute("SELECT DISTINCT conformite_limites_pc_prelevement "
                         "FROM fact_prelevement").fetchall() == [("NR",)]


def test_ligne_incomplete_rejetee_conservee_avec_motif(tmp_path, lignes, perimetre, source):
    lignes[0]["code_commune"] = None
    base = tmp_path / "db.sqlite"
    dossier = controler_lot(preparer_lot(tmp_path, lignes, perimetre, source), SEUILS_ECHANTILLON)
    charger_lot(dossier, perimetre, base)
    with sqlite3.connect(base) as c:
        motif, brute = c.execute("SELECT motif, ligne_brute FROM rejets").fetchone()
    assert motif == "champ_obligatoire_vide:code_commune"
    assert json.loads(brute)["code_prelevement"] == lignes[0]["code_prelevement"]
    assert compter(base, "fact_mesure") == len(lignes) - 1


def test_lot_rejete_jamais_charge(tmp_path, lignes, perimetre, source):
    lignes.append({**lignes[0], "resultat_alphanumerique": "999"})
    dossier = preparer_lot(tmp_path, lignes, perimetre, source)
    with pytest.raises(ControleQualiteEchoue):
        controler_lot(dossier)
    with pytest.raises(RuntimeError, match="non validé"):
        charger_lot(dossier, perimetre, tmp_path / "db.sqlite")


def test_chargement_idempotent(tmp_path, lignes, perimetre, source):
    base = tmp_path / "db.sqlite"
    dossier = controler_lot(preparer_lot(tmp_path, lignes, perimetre, source))
    premier = charger_lot(dossier, perimetre, base)
    second = charger_lot(dossier, perimetre, base)
    assert premier == second
    assert compter(base, "fact_mesure") == len(lignes)
    assert compter(base, "fact_prelevement") == premier["nb_prelevements"]
    assert compter(base, "dim_station") == premier["nb_stations"] == 1
    assert compter(base, "dim_parametre") == premier["nb_parametres"] == len(lignes)


def test_relance_applique_corrections_et_suppressions(tmp_path, lignes, perimetre, source):
    base = tmp_path / "db.sqlite"
    charger_lot(controler_lot(preparer_lot(tmp_path, lignes, perimetre, source, "r1")),
                perimetre, base)
    retiree = lignes.pop()
    lignes[0]["resultat_alphanumerique"] = "9,9"
    charger_lot(controler_lot(preparer_lot(tmp_path, lignes, perimetre, source, "r2")),
                perimetre, base)
    with sqlite3.connect(base) as c:
        assert c.execute("SELECT COUNT(*) FROM fact_mesure").fetchone()[0] == len(lignes)
        assert c.execute(
            "SELECT COUNT(*) FROM fact_mesure WHERE code_prelevement = ? "
            "AND code_parametre = ? AND code_lieu_analyse = ?",
            (retiree["code_prelevement"], retiree["code_parametre"],
             retiree["code_lieu_analyse"]),
        ).fetchone()[0] == 0
        assert 9.9 in {r[0] for r in c.execute("SELECT valeur_numerique FROM fact_mesure")}
        assert {r[0] for r in c.execute("SELECT run_id FROM fact_mesure")} == {"r2"}


def test_agregats_coherents_avec_le_detail(tmp_path, lignes, perimetre, source):
    base = tmp_path / "db.sqlite"
    charger_lot(controler_lot(preparer_lot(tmp_path, lignes, perimetre, source)), perimetre, base)
    volumes = construire_agregats(base)
    assert set(volumes) == {"agg_qualite_commune", "agg_parametres"}
    with sqlite3.connect(base) as c:
        total_commune = c.execute(
            "SELECT SUM(nb_analyses) FROM agg_qualite_commune WHERE type_periode = 'total'"
        ).fetchone()[0]
        total_mois = c.execute(
            "SELECT SUM(nb_analyses) FROM agg_parametres WHERE type_periode = 'mois'"
        ).fetchone()[0]
    assert total_commune == total_mois == len(lignes)


def test_vues_de_consultation_rejoignent_l_etoile(tmp_path, lignes, perimetre, source):
    base = tmp_path / "db.sqlite"
    charger_lot(controler_lot(preparer_lot(tmp_path, lignes, perimetre, source)), perimetre, base)
    with sqlite3.connect(base) as c:
        assert c.execute("SELECT COUNT(*) FROM v_mesures").fetchone()[0] == len(lignes)
        commune, conformite = c.execute(
            "SELECT code_commune, conformite_limites_bact_prelevement FROM v_prelevements"
        ).fetchone()
    assert commune == lignes[0]["code_commune"]
    assert conformite == lignes[0]["conformite_limites_bact_prelevement"]


def test_ancien_modele_migre(tmp_path, lignes, perimetre, source):
    base = tmp_path / "db.sqlite"
    with sqlite3.connect(base) as c:
        c.execute("CREATE TABLE prelevements (code_prelevement TEXT PRIMARY KEY)")
        c.execute("CREATE TABLE fact_analyses_eau (cle_analyse TEXT PRIMARY KEY)")
    charger_lot(controler_lot(preparer_lot(tmp_path, lignes, perimetre, source)), perimetre, base)
    with sqlite3.connect(base) as c:
        tables = {r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert {"prelevements", "fact_analyses_eau"}.isdisjoint(tables)
    assert compter(base, "fact_mesure") == len(lignes)


def test_relance_du_nettoyage_efface_les_fichiers_de_la_tentative_precedente(
        tmp_path, lignes, perimetre, source):
    propre = Path(preparer_lot(tmp_path, lignes, perimetre, source))
    (propre / "chargement.json").write_text("{}", encoding="utf-8")  # tentative précédente
    assert Path(preparer_lot(tmp_path, lignes, perimetre, source)) == propre
    assert not (propre / "chargement.json").exists()
    assert not propre.with_name(propre.name + ".tmp").exists()
