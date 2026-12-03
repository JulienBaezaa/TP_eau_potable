import pytest
import requests

from conftest import FausseReponse, FausseSession, pages_api
from eau_potable.hubeau_client import (
    RequeteInvalide,
    SourceIndisponible,
    compter,
    get_json,
    iterer_pages,
)


def test_pagination_suit_next_jusqu_a_null(lignes, perimetre, source):
    session = FausseSession(pages_api(lignes, taille=2))
    pages = list(iterer_pages(session, perimetre, source=source, dormir=lambda s: None))
    assert [len(p.data) for p in pages] == [2, 2, 1]
    assert [a["page"] for a in session.appels] == [1, 2, 3]
    assert session.appels[0]["date_max_prelevement"] == "2026-06-30T23:59:59"


def test_pagination_s_arrete_sur_page_vide_meme_si_next_present(perimetre, source):
    session = FausseSession([FausseReponse(206, {"count": 5, "data": [], "next": "…"})])
    assert len(list(iterer_pages(session, perimetre, source=source))) == 1


def test_retry_sur_502_puis_succes(source):
    attentes = []
    session = FausseSession([
        FausseReponse(502, text="<html>Proxy Error</html>"),
        requests.Timeout("lent"),
        FausseReponse(206, {"count": 1, "data": [], "next": None}),
    ])
    status, body = get_json(session, {}, source=source, dormir=attentes.append)
    assert status == 206 and body["count"] == 1
    assert len(attentes) == 2


def test_echec_apres_toutes_les_tentatives(source):
    session = FausseSession([FausseReponse(503)] * source.max_retries)
    with pytest.raises(SourceIndisponible):
        get_json(session, {}, source=source, dormir=lambda s: None)
    assert len(session.appels) == source.max_retries


def test_erreur_400_non_reessayee(source):
    session = FausseSession([FausseReponse(400, {"field_errors": ["size"]})])
    with pytest.raises(RequeteInvalide):
        get_json(session, {}, source=source, dormir=lambda s: None)
    assert len(session.appels) == 1


def test_compter_utilise_size_1(perimetre, source):
    session = FausseSession([FausseReponse(206, {"count": 69182, "data": [{}], "next": "…"})])
    assert compter(session, perimetre, source=source) == 69182
    assert session.appels[0]["size"] == 1
