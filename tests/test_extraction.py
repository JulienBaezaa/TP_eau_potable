from pathlib import Path

import pytest

from conftest import FausseReponse, FausseSession, pages_api
from eau_potable.extraction import (
    ExtractionIncoherente,
    SourceVide,
    extraire_brut,
    lire_lot_brut,
    verifier_source,
)


def test_extraction_ecrit_pages_et_manifeste(tmp_path, lignes, perimetre, source):
    dossier = extraire_brut(
        "manual__2026-12-03T09:00:00+00:00", perimetre, source, tmp_path,
        session=FausseSession(pages_api(lignes, 2)), dormir=lambda s: None,
    )
    manifeste, relues = lire_lot_brut(Path(dossier))
    assert relues == lignes
    assert manifeste["count_annonce"] == manifeste["nb_lignes_recues"] == 5
    assert ":" not in dossier.split("/")[-1]
    assert not list(tmp_path.rglob("*.tmp"))


def test_extraction_echoue_si_volume_different_du_count(tmp_path, lignes, perimetre, source):
    with pytest.raises(ExtractionIncoherente):
        extraire_brut("r1", perimetre, source, tmp_path,
                      session=FausseSession(pages_api(lignes, 5, count=6)))
    assert not any(p.name == "r1" for p in tmp_path.rglob("*"))


def test_extraction_echoue_si_count_change_entre_pages(tmp_path, lignes, perimetre, source):
    reponses = pages_api(lignes, 2)
    reponses[1]._body["count"] = 6
    with pytest.raises(ExtractionIncoherente):
        extraire_brut("r1", perimetre, source, tmp_path, session=FausseSession(reponses))


def test_verifier_source_vide(perimetre, source):
    session = FausseSession([FausseReponse(200, {"count": 0, "data": [], "next": None})])
    with pytest.raises(SourceVide):
        verifier_source(perimetre, session=session, source=source)
