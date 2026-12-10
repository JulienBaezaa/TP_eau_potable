"""Configuration centrale du périmètre et de la source Hub'Eau.

Ce module est l'UNIQUE endroit où le périmètre (département, fenêtre
temporelle) et les paramètres d'accès à l'API sont définis. Le script
d'exploration et, plus tard, toutes les tâches du DAG l'importent :
aucune tâche ne doit redéfinir ces valeurs (exigence « configuration du
périmètre non dispersée »).

Chaque valeur peut être surchargée par une variable d'environnement, ce qui
permet par exemple de simuler une source indisponible en démonstration
(HUBEAU_BASE_URL=https://url-invalide.example) sans modifier le code.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import date
from pathlib import Path


@dataclass(frozen=True)
class Perimetre:
    """Périmètre métier de l'extraction (voir docs/01_source_donnees.md §2)."""

    code_departement: str
    nom_departement: str
    date_min: date  # incluse
    date_max: date  # incluse

    @property
    def nb_jours(self) -> int:
        return (self.date_max - self.date_min).days + 1

    def as_api_params(self) -> dict[str, str]:
        """Filtres envoyés à l'API.

        PIÈGE observé à l'exploration (docs/01_source_donnees.md §4.4) :
        Hub'Eau compare des date-heures. « date_max_prelevement=2026-06-30 »
        est lu comme 2026-06-30T00:00:00, ce qui EXCLUT tous les prélèvements
        du dernier jour (254 lignes perdues sur notre périmètre). Le format
        avec espace annoncé par la doc (« 2026-06-30 23:59:59 ») est ignoré
        silencieusement ; seul le format ISO avec « T » fonctionne.
        """
        return {
            "code_departement": self.code_departement,
            "date_min_prelevement": f"{self.date_min.isoformat()}T00:00:00",
            "date_max_prelevement": f"{self.date_max.isoformat()}T23:59:59",
        }


@dataclass(frozen=True)
class SourceConfig:
    """Paramètres techniques d'accès à l'API Hub'Eau."""

    base_url: str
    endpoint: str
    page_size: int  # lignes demandées par page
    timeout_s: int  # délai maximal d'une requête HTTP
    max_retries: int  # tentatives par page en cas d'erreur transitoire
    backoff_s: float  # attente initiale entre deux tentatives (exponentielle)

    @property
    def url(self) -> str:
        return f"{self.base_url.rstrip('/')}/{self.endpoint.lstrip('/')}"


PERIMETRE = Perimetre(
    code_departement=os.getenv("EAU_CODE_DEPARTEMENT", "35"),
    nom_departement=os.getenv("EAU_NOM_DEPARTEMENT", "Ille-et-Vilaine"),
    date_min=date.fromisoformat(os.getenv("EAU_DATE_MIN", "2026-01-01")),
    date_max=date.fromisoformat(os.getenv("EAU_DATE_MAX", "2026-06-30")),
)

SOURCE = SourceConfig(
    base_url=os.getenv("HUBEAU_BASE_URL", "https://hubeau.eaufrance.fr/api/v1"),
    endpoint="qualite_eau_potable/resultats_dis",
    page_size=int(os.getenv("HUBEAU_PAGE_SIZE", "5000")),
    timeout_s=int(os.getenv("HUBEAU_TIMEOUT_S", "90")),
    max_retries=int(os.getenv("HUBEAU_MAX_RETRIES", "4")),
    backoff_s=float(os.getenv("HUBEAU_BACKOFF_S", "5")),
)

# Codes HTTP renvoyés par Hub'Eau pour une réponse valide :
#   200 = toutes les lignes tiennent dans la page, 206 = d'autres pages existent.
HTTP_OK = {200, 206}
# Codes considérés comme transitoires (réessayables). Observé pendant
# l'exploration : des 502 « Proxy Error » intermittents sur des requêtes valides.
HTTP_RETRYABLE = {429, 500, 502, 503, 504}


@dataclass(frozen=True)
class Stockage:
    """Emplacements des zones du pipeline (brute, nettoyée, base finale, exports)."""

    data_dir: Path

    @property
    def zone_brute(self) -> Path:
        return self.data_dir / "raw"

    @property
    def zone_nettoyee(self) -> Path:
        return self.data_dir / "clean"

    @property
    def base_sqlite(self) -> Path:
        return self.data_dir / "eau_potable.db"

    @property
    def zone_exports(self) -> Path:
        return self.data_dir / "exports"


# Racine du projet en local ; /opt/airflow dans le conteneur (dags/ y est monté).
_RACINE = Path(__file__).resolve().parents[2]
STOCKAGE = Stockage(data_dir=Path(os.getenv("EAU_DATA_DIR", str(_RACINE / "data"))))


@dataclass(frozen=True)
class SeuilsQualite:
    """Seuils des contrôles de qualité (voir docs/02_pipeline.md §5)."""

    taux_rejet_max_pct: float  # au-delà, le lot est jugé inexploitable
    taux_statut_inconnu_max_pct: float  # résultats texte non interprétés
    taux_non_mesure_alerte_pct: float  # avertissement seulement


SEUILS = SeuilsQualite(
    taux_rejet_max_pct=float(os.getenv("EAU_TAUX_REJET_MAX_PCT", "1")),
    taux_statut_inconnu_max_pct=float(os.getenv("EAU_TAUX_INCONNU_MAX_PCT", "0.5")),
    taux_non_mesure_alerte_pct=float(os.getenv("EAU_TAUX_NON_MESURE_ALERTE_PCT", "1")),
)


def valider_perimetre(p: Perimetre = PERIMETRE) -> None:
    """Refuse un périmètre hors cahier des charges (6 à 12 mois, 1 département)."""
    if p.date_min > p.date_max:
        raise ValueError(f"date_min {p.date_min} postérieure à date_max {p.date_max}")
    # 6 mois ≈ 181 jours minimum, 12 mois = 366 jours maximum (année bissextile).
    if not 181 <= p.nb_jours <= 366:
        raise ValueError(
            f"Fenêtre de {p.nb_jours} jours : le cahier des charges impose 6 à 12 mois"
        )
    if not p.code_departement or "," in p.code_departement:
        raise ValueError("Un seul code département est attendu")
