"""DAG Airflow : qualité de l'eau potable (Hub'Eau → SQLite).

Le DAG ne contient que l'orchestration ; la logique de chaque tâche vit dans
le paquet eau_potable/ (testable sans Airflow). Seuls des chemins de lots
transitent par XCom, jamais les données elles-mêmes.

    verifier_source → extraire_brut → nettoyer → controler_qualite
                    → charger_sqlite → publier_indicateurs
"""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import dag, get_current_context, task

from eau_potable import chargement, extraction, indicateurs, nettoyage, qualite
from eau_potable.config import PERIMETRE, valider_perimetre

DEFAULT_ARGS = {
    "owner": "equipe-data",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(minutes=20),
}


@dag(
    dag_id="qualite_eau_potable",
    description=(
        f"Contrôle sanitaire de l'eau, département {PERIMETRE.code_departement}, "
        f"{PERIMETRE.date_min} → {PERIMETRE.date_max}"
    ),
    schedule="0 6 1 * *",  # le 1er de chaque mois : la source publie avec ~2 mois de retard
    start_date=pendulum.datetime(2026, 12, 1, tz="Europe/Paris"),
    catchup=False,
    max_active_runs=1,  # SQLite : un seul écrivain à la fois
    default_args=DEFAULT_ARGS,
    tags=["eau-potable", "hubeau", "sqlite"],
    doc_md=__doc__,
)
def qualite_eau_potable():
    @task(retries=3)
    def verifier_source() -> int:
        valider_perimetre()
        return extraction.verifier_source()

    @task
    def extraire_brut(count_annonce: int) -> str:
        return extraction.extraire_brut(run_id=get_current_context()["run_id"])

    @task(retries=0)  # déterministe : réessayer ne changerait rien
    def nettoyer(dossier_brut: str) -> str:
        return nettoyage.nettoyer_lot(dossier_brut)

    @task(retries=0)
    def controler_qualite(dossier_nettoye: str) -> str:
        return qualite.controler_lot(dossier_nettoye)

    @task
    def charger_sqlite(dossier_nettoye: str) -> dict:
        return chargement.charger_lot(dossier_nettoye)

    @task
    def publier_indicateurs(volumes: dict) -> list[str]:
        return indicateurs.publier_indicateurs()

    brut = extraire_brut(verifier_source())
    valide = controler_qualite(nettoyer(brut))
    publier_indicateurs(charger_sqlite(valide))


qualite_eau_potable()
