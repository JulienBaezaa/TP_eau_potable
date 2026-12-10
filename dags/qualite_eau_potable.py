"""DAG Airflow : qualité de l'eau potable (Hub'Eau → SQLite).

Le DAG ne contient que l'orchestration ; la logique de chaque tâche vit dans
le paquet eau_potable/ (testable sans Airflow). Seuls des chemins de lots et
des compteurs transitent par XCom, jamais les données elles-mêmes.

    verifier_source → extraire_brut → nettoyer → controler_qualite
        → charger_sqlite → construire_agregats → publier_synthese
        → valider_resultats → auditer_execution

auditer_execution s'exécute dans tous les cas (trigger_rule all_done) : elle
écrit la ligne run_audit, puis échoue si une tâche amont a échoué.
"""

from __future__ import annotations

import json
from datetime import timedelta

import pendulum
from airflow.sdk import Param, dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException

from eau_potable import agregats, audit, chargement, extraction, nettoyage, qualite, synthese
from eau_potable.config import PERIMETRE, valider_perimetre
from eau_potable.hubeau_client import RequeteInvalide

# Incidents qu'aucune nouvelle tentative ne corrigera : échec immédiat, sans retry.
NON_REESSAYABLES = (RequeteInvalide, extraction.SourceVide, ValueError)

DEFAULT_ARGS = {
    "owner": "equipe-data",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(minutes=20),
}
TACHES_METIER = [
    "verifier_source", "extraire_brut", "nettoyer", "controler_qualite",
    "charger_sqlite", "construire_agregats", "publier_synthese", "valider_resultats",
]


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
    params={
        "rejouer_dernier_lot_brut": Param(
            False,
            type="boolean",
            title="Rejouer le dernier lot brut (API non appelée)",
            description=(
                "À utiliser si l'API Hub'Eau est en panne : le DAG retraite le dernier lot "
                "téléchargé avec succès. L'origine est tracée dans run_audit.source_donnees."
            ),
        ),
    },
)
def qualite_eau_potable():
    def mode_rejeu() -> bool:
        return bool(get_current_context()["params"]["rejouer_dernier_lot_brut"])

    @task(retries=2, retry_delay=timedelta(seconds=30))
    def verifier_source() -> int:
        try:
            valider_perimetre()
            if mode_rejeu():
                lot = extraction.dernier_lot_brut()
                return json.loads((lot / extraction.MANIFESTE).read_text())["count_annonce"]
            return extraction.verifier_source()
        except (*NON_REESSAYABLES, extraction.AucunLotBrut) as exc:
            raise AirflowFailException(str(exc)) from exc

    @task
    def extraire_brut(count_annonce: int) -> str:
        run_id = get_current_context()["run_id"]
        try:
            if mode_rejeu():
                return extraction.rejouer_lot_brut(run_id)
            return extraction.extraire_brut(run_id=run_id)
        except (*NON_REESSAYABLES, extraction.AucunLotBrut) as exc:
            raise AirflowFailException(str(exc)) from exc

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
    def construire_agregats(volumes: dict) -> dict:
        return agregats.construire_agregats()

    @task
    def publier_synthese(volumes_agregats: dict) -> str:
        return synthese.publier_synthese(get_current_context()["run_id"])

    @task(retries=0)  # requête de validation : un résultat incohérent ne se corrige pas seul
    def valider_resultats(dossier_export: str) -> dict:
        try:
            return synthese.valider_resultats(dossier_export)
        except synthese.ResultatsIncoherents as exc:
            raise AirflowFailException(str(exc)) from exc

    @task(retries=0, trigger_rule="all_done")
    def auditer_execution() -> None:
        ctx = get_current_context()
        ti, dag_run = ctx["ti"], ctx["dag_run"]
        etats = ti.get_task_states(dag_id=ti.dag_id, run_ids=[ti.run_id])[ti.run_id]
        debut = dag_run.start_date.isoformat(timespec="seconds") if dag_run.start_date else None
        audit.enregistrer_audit(
            audit.construire_audit(ti.run_id, etats, TACHES_METIER, debut_utc=debut)
        )

    brut = extraire_brut(verifier_source())
    valide = controler_qualite(nettoyer(brut))
    export = publier_synthese(construire_agregats(charger_sqlite(valide)))
    valider_resultats(export) >> auditer_execution()


qualite_eau_potable()
