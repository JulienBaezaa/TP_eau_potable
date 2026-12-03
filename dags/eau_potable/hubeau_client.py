"""Accès HTTP à l'API Hub'Eau : retries, pagination et comptage.

Les règles viennent de l'exploration (docs/01_source_donnees.md §4.3 et §8) :
  * la fin de pagination est signalée par « next = null » (le code HTTP vaut
    206 jusqu'à la dernière page, il ne permet pas de conclure) ;
  * des 502 « Proxy Error » intermittents imposent des retries exponentiels ;
  * une erreur 4xx (hors 429) est une requête invalide : on échoue tout de suite.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass

import requests

from eau_potable.config import HTTP_OK, HTTP_RETRYABLE, SOURCE, Perimetre, SourceConfig

log = logging.getLogger(__name__)

USER_AGENT = "tp-airflow-qualite-eau/1.0"


class SourceIndisponible(RuntimeError):
    """La source ne répond pas correctement après toutes les tentatives."""


class RequeteInvalide(RuntimeError):
    """La source rejette la requête (4xx) : réessayer ne changera rien."""


@dataclass(frozen=True)
class Page:
    numero: int
    http_status: int
    count: int
    data: list[dict]
    suivante: bool


def get_json(
    session: requests.Session,
    params: dict,
    source: SourceConfig = SOURCE,
    dormir: Callable[[float], None] = time.sleep,
) -> tuple[int, dict]:
    """GET avec délai maximal et backoff exponentiel sur les erreurs transitoires."""
    derniere_erreur = ""
    for tentative in range(1, source.max_retries + 1):
        try:
            resp = session.get(source.url, params=params, timeout=source.timeout_s)
        except (requests.ConnectionError, requests.Timeout) as exc:
            derniere_erreur = f"{type(exc).__name__}: {exc}"
        else:
            if resp.status_code in HTTP_OK:
                try:
                    return resp.status_code, resp.json()
                except ValueError:
                    derniere_erreur = f"HTTP {resp.status_code} mais corps non JSON"
            elif resp.status_code in HTTP_RETRYABLE:
                derniere_erreur = f"HTTP {resp.status_code}"
            else:
                raise RequeteInvalide(
                    f"HTTP {resp.status_code} non réessayable : {resp.text[:300]}"
                )
        if tentative < source.max_retries:
            attente = source.backoff_s * 2 ** (tentative - 1)
            log.warning(
                "Tentative %d/%d échouée (%s), nouvel essai dans %.0fs",
                tentative, source.max_retries, derniere_erreur, attente,
            )
            dormir(attente)
    raise SourceIndisponible(
        f"{source.url} indisponible après {source.max_retries} tentatives "
        f"(dernière erreur : {derniere_erreur})"
    )


def compter(session: requests.Session, perimetre: Perimetre, **kwargs) -> int:
    """Nombre de lignes annoncé par l'API sur le périmètre (appel avec size=1)."""
    _, body = get_json(session, {**perimetre.as_api_params(), "size": 1, "page": 1}, **kwargs)
    return int(body["count"])


def iterer_pages(
    session: requests.Session,
    perimetre: Perimetre,
    source: SourceConfig = SOURCE,
    **kwargs,
) -> Iterator[Page]:
    """Parcourt toutes les pages ; s'arrête sur « next = null » ou sur une page vide."""
    numero = 1
    while True:
        params = {**perimetre.as_api_params(), "size": source.page_size, "page": numero}
        status, body = get_json(session, params, source=source, **kwargs)
        page = Page(
            numero=numero,
            http_status=status,
            count=int(body["count"]),
            data=body.get("data") or [],
            suivante=body.get("next") is not None,
        )
        yield page
        if not page.suivante or not page.data:
            return
        numero += 1


def nouvelle_session() -> requests.Session:
    session = requests.Session()
    session.headers["User-Agent"] = USER_AGENT
    return session
