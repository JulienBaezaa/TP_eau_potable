import json
import sqlite3

import pytest

from conftest import SEUILS_ECHANTILLON, FausseSession, pages_api
from eau_potable.audit import ExecutionEnEchec, construire_audit, enregistrer_audit
from eau_potable.chargement import charger_lot
from eau_potable.extraction import extraire_brut
from eau_potable.nettoyage import nettoyer_lot
from eau_potable.qualite import ControleQualiteEchoue, controler_lot

TACHES = ["verifier_source", "extraire_brut", "nettoyer", "controler_qualite", "charger_sqlite"]


def zones(tmp_path):
    return {"zone_brute": tmp_path / "raw", "zone_nettoyee": tmp_path / "clean"}


def test_audit_succes_trace_les_volumes(tmp_path, lignes, perimetre, source):
    lignes[0]["date_prelevement"] = "invalide"
    brut = extraire_brut("r1", perimetre, source, tmp_path / "raw",
                         session=FausseSession(pages_api(lignes, 2)))
    propre = nettoyer_lot(brut, perimetre, tmp_path / "raw", tmp_path / "clean")
    charger_lot(controler_lot(propre, SEUILS_ECHANTILLON), perimetre, tmp_path / "db.sqlite")

    a = construire_audit("r1", dict.fromkeys(TACHES, "success"), TACHES,
                         perimetre=perimetre, **zones(tmp_path))
    assert a["statut"] == "succes" and a["statut_qualite"] == "accepte"
    assert a["source_donnees"] == "api"
    assert (a["nb_lignes_extraites"], a["nb_lignes_transformees"],
            a["nb_lignes_rejetees"], a["nb_lignes_chargees"]) == (5, 4, 1, 4)
    enregistrer_audit(a, tmp_path / "db.sqlite")
    enregistrer_audit(a, tmp_path / "db.sqlite")  # même run relancé : pas de doublon
    with sqlite3.connect(tmp_path / "db.sqlite") as c:
        assert c.execute("SELECT COUNT(*) FROM run_audit").fetchone()[0] == 1


def test_audit_echec_qualite_ecrit_puis_echoue(tmp_path, lignes, perimetre, source):
    lignes.append({**lignes[0], "resultat_alphanumerique": "999"})  # doublon conflictuel
    brut = extraire_brut("r1", perimetre, source, tmp_path / "raw",
                         session=FausseSession(pages_api(lignes, 2)))
    propre = nettoyer_lot(brut, perimetre, tmp_path / "raw", tmp_path / "clean")
    with pytest.raises(ControleQualiteEchoue):
        controler_lot(propre)

    etats = {"verifier_source": "success", "extraire_brut": "success", "nettoyer": "success",
             "controler_qualite": "failed", "charger_sqlite": "upstream_failed"}
    a = construire_audit("r1", etats, TACHES, perimetre=perimetre, **zones(tmp_path))
    assert a["tache_en_echec"] == "controler_qualite"
    # 1 ligne sur 6 écartée : le taux de rejet dépasse aussi le seuil de 1 %
    assert a["controles_en_echec"] == "taux_rejet_pct, doublons_conflictuels"
    assert a["nb_lignes_chargees"] is None
    with pytest.raises(ExecutionEnEchec, match="controler_qualite"):
        enregistrer_audit(a, tmp_path / "db.sqlite")
    with sqlite3.connect(tmp_path / "db.sqlite") as c:
        statut, etats_json = c.execute("SELECT statut, etats_taches FROM run_audit").fetchone()
    assert statut == "echec"
    assert json.loads(etats_json)["charger_sqlite"] == "upstream_failed"


def test_audit_source_indisponible_sans_fichiers(tmp_path, perimetre):
    etats = {"verifier_source": "failed", **dict.fromkeys(TACHES[1:], "upstream_failed")}
    a = construire_audit("r9", etats, TACHES, perimetre=perimetre, **zones(tmp_path))
    assert a["tache_en_echec"] == "verifier_source"
    assert a["nb_lignes_extraites"] is None and a["statut_qualite"] is None
    assert a["source_donnees"] is None


def test_audit_ignore_les_fichiers_d_une_tentative_precedente(
        tmp_path, lignes, perimetre, source):
    brut = extraire_brut("r1", perimetre, source, tmp_path / "raw",
                         session=FausseSession(pages_api(lignes, 2)))
    propre = nettoyer_lot(brut, perimetre, tmp_path / "raw", tmp_path / "clean")
    charger_lot(controler_lot(propre, SEUILS_ECHANTILLON), perimetre, tmp_path / "db.sqlite")
    # « Clear » du run : l'extraction échoue cette fois, les fichiers d'avant restent sur disque
    etats = {"verifier_source": "success", "extraire_brut": "failed",
             **dict.fromkeys(TACHES[2:], "upstream_failed")}
    a = construire_audit("r1", etats, TACHES, perimetre=perimetre, **zones(tmp_path))
    assert a["source_donnees"] is None and a["statut_qualite"] is None
    assert (a["nb_lignes_extraites"], a["nb_lignes_transformees"],
            a["nb_lignes_chargees"]) == (None, None, None)


def test_migration_ajoute_source_donnees_aux_bases_existantes(tmp_path):
    import sqlite3 as sq

    from eau_potable.chargement import connecter

    base = tmp_path / "ancienne.db"
    with sq.connect(base) as c:
        c.execute("CREATE TABLE run_audit (run_id TEXT PRIMARY KEY)")
    conn = connecter(base)
    colonnes = {r[1] for r in conn.execute("PRAGMA table_info(run_audit)")}
    conn.close()
    assert "source_donnees" in colonnes
