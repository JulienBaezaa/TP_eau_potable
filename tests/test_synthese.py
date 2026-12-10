import csv
import json
import sqlite3
from pathlib import Path

import pytest

from eau_potable.agregats import construire_agregats
from eau_potable.chargement import charger_lot
from eau_potable.qualite import controler_lot
from eau_potable.synthese import (
    COMMUNES_CSV,
    SYNTHESE,
    VALIDATION,
    ResultatsIncoherents,
    publier_synthese,
    valider_resultats,
)
from test_qualite_chargement import preparer_lot

INDICATEURS = ("i1_volumes", "i2_couverture", "i3_conformite", "i4_communes", "i5_parametres",
               "i6_mois", "i7_limites", "question_a", "question_b")


@pytest.fixture
def base(tmp_path, lignes, perimetre, source) -> Path:
    base = tmp_path / "db.sqlite"
    charger_lot(controler_lot(preparer_lot(tmp_path, lignes, perimetre, source)), perimetre, base)
    construire_agregats(base)
    return base


def test_export_repond_aux_indicateurs(tmp_path, base, lignes, perimetre):
    dossier = Path(publier_synthese("r1", perimetre, base, tmp_path / "exports"))
    assert dossier == tmp_path / "exports" / "35_2026-01-01_2026-06-30" / "r1"
    synthese = json.loads((dossier / SYNTHESE).read_text(encoding="utf-8"))
    ind = synthese["indicateurs"]
    assert tuple(ind) == INDICATEURS
    assert all(ind[k]["question"] and ind[k]["limites"] for k in INDICATEURS)
    assert "denominateur" in ind["i3_conformite"]
    assert ind["i1_volumes"]["resultat"]["nb_analyses"] == len(lignes)
    assert ind["i1_volumes"]["resultat"]["nb_prelevements"] == len(
        {l["code_prelevement"] for l in lignes})
    with (dossier / COMMUNES_CSV).open(encoding="utf-8") as f:
        communes = list(csv.DictReader(f, delimiter=";"))
    assert communes[0]["nom_commune"] == ind["i4_communes"]["resultat"]["top"][0]["nom_commune"]
    assert sum(int(c["nb_analyses"]) for c in communes) == len(lignes)


def test_validation_finale_ok(tmp_path, base, lignes, perimetre, caplog):
    dossier = publier_synthese("r1", perimetre, base, tmp_path / "exports")
    with caplog.at_level("INFO"):
        resultat = valider_resultats(dossier, perimetre, base)
    assert resultat["statut"] == "valide" and resultat["nb_analyses"] == len(lignes)
    assert "Validation finale" in caplog.text and "ÉCHEC" not in caplog.text
    assert json.loads((Path(dossier) / VALIDATION).read_text())["statut"] == "valide"


def test_validation_echoue_si_agregats_incoherents(tmp_path, base, perimetre):
    dossier = publier_synthese("r1", perimetre, base, tmp_path / "exports")
    with sqlite3.connect(base) as c:
        c.execute("UPDATE agg_qualite_commune SET nb_analyses = nb_analyses + 1")
    with pytest.raises(ResultatsIncoherents, match="agg_communes_analyses"):
        valider_resultats(dossier, perimetre, base)
    assert json.loads((Path(dossier) / VALIDATION).read_text())["statut"] == "echec"


def test_validation_echoue_si_export_ne_correspond_plus_a_la_base(tmp_path, base, perimetre):
    dossier = publier_synthese("r1", perimetre, base, tmp_path / "exports")
    with sqlite3.connect(base) as c:  # base modifiée après la publication de l'export
        c.execute("DELETE FROM fact_mesure WHERE rowid = (SELECT MIN(rowid) FROM fact_mesure)")
    with pytest.raises(ResultatsIncoherents, match="export_i1_analyses"):
        valider_resultats(dossier, perimetre, base)


def test_validation_echoue_si_fenetre_vide(tmp_path, base, perimetre):
    vide = perimetre.__class__("35", "Ille-et-Vilaine", perimetre.date_min.replace(year=2020),
                               perimetre.date_max.replace(year=2020))
    dossier = publier_synthese("r1", vide, base, tmp_path / "exports")
    with pytest.raises(ResultatsIncoherents, match="analyses_fenetre_non_vide"):
        valider_resultats(dossier, vide, base)


def test_conformite_non_renseignee_comptee_dans_i3(tmp_path, lignes, perimetre, source):
    for l in lignes:
        l["conformite_limites_pc_prelevement"] = None
    base = tmp_path / "db.sqlite"
    charger_lot(controler_lot(preparer_lot(tmp_path, lignes, perimetre, source)), perimetre, base)
    construire_agregats(base)
    dossier = Path(publier_synthese("r1", perimetre, base, tmp_path / "exports"))
    i3 = json.loads((dossier / SYNTHESE).read_text(encoding="utf-8"))["indicateurs"][
        "i3_conformite"]["resultat"]
    pc = next(l for l in i3 if l["indicateur"] == "limites_pc")
    nb_p = len({l["code_prelevement"] for l in lignes})
    assert pc["nb_non_renseigne"] == nb_p and pc["nb_evalues"] == 0
    assert pc["taux_conformite_pct"] is None
