from __future__ import annotations

import copy
import json
import sys
from datetime import date
from pathlib import Path

import pytest

RACINE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RACINE / "dags"))

from eau_potable.config import Perimetre, SeuilsQualite, SourceConfig  # noqa: E402

ECHANTILLON = RACINE / "data_sample" / "exemple_reponse_api.json"

# 1 ligne rejetée sur 5 = 20 % : seuil relevé pour tester la conservation des rejets.
SEUILS_ECHANTILLON = SeuilsQualite(taux_rejet_max_pct=50, taux_statut_inconnu_max_pct=0.5,
                                   taux_non_mesure_alerte_pct=1)


@pytest.fixture
def perimetre() -> Perimetre:
    return Perimetre("35", "Ille-et-Vilaine", date(2026, 1, 1), date(2026, 6, 30))


@pytest.fixture
def source() -> SourceConfig:
    return SourceConfig("https://api.test/v1", "resultats", page_size=2, timeout_s=1,
                        max_retries=3, backoff_s=0)


@pytest.fixture
def lignes() -> list[dict]:
    """Les 5 lignes réelles de l'échantillon brut conservé à l'exploration."""
    body = json.loads(ECHANTILLON.read_text(encoding="utf-8"))["reponse"]
    return copy.deepcopy(body["data"])


class FausseReponse:
    def __init__(self, status_code: int, body=None, text: str = ""):
        self.status_code = status_code
        self._body = body
        self.text = text or json.dumps(body)

    def json(self):
        if self._body is None:
            raise ValueError("pas de JSON")
        return self._body


class FausseSession:
    """Rejoue une liste de réponses (ou d'exceptions) et note les paramètres reçus."""

    def __init__(self, reponses):
        self.reponses = list(reponses)
        self.appels: list[dict] = []

    def get(self, url, params=None, timeout=None):
        self.appels.append(dict(params or {}))
        r = self.reponses.pop(0)
        if isinstance(r, Exception):
            raise r
        return r

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def pages_api(lignes: list[dict], taille: int, count: int | None = None) -> list[FausseReponse]:
    """Découpe des lignes en réponses paginées au format Hub'Eau."""
    morceaux = [lignes[i:i + taille] for i in range(0, len(lignes), taille)] or [[]]
    total = len(lignes) if count is None else count
    return [
        FausseReponse(206, {"count": total, "data": m,
                            "next": "…" if i < len(morceaux) - 1 else None})
        for i, m in enumerate(morceaux)
    ]
