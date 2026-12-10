"""Tâche « charger » : zone nettoyée → base SQLite, de façon idempotente.

Stratégie : remplacement atomique de la fenêtre. Dans UNE transaction, on
supprime tout ce que la base contient pour (département, fenêtre) puis on
insère le lot validé. Relancer le DAG donne donc exactement le même état,
prend en compte les corrections ARS et les lignes supprimées à la source, et
un échec au milieu laisse la base dans son état précédent (rollback).
"""

from __future__ import annotations

import json
import logging
import sqlite3
from datetime import date, datetime
from pathlib import Path

from eau_potable.config import PERIMETRE, STOCKAGE, Perimetre
from eau_potable.nettoyage import FICHIERS, RESUME, lire_jeu
from eau_potable.qualite import RAPPORT

log = logging.getLogger(__name__)

SQL_DIR = Path(__file__).with_name("sql")
BILAN_CHARGEMENT = "chargement.json"

COLONNES = {
    "prelevements": (
        "code_prelevement", "date_prelevement", "date_jour", "mois", "code_departement",
        "nom_departement", "code_commune", "nom_commune", "nom_uge", "nom_distributeur",
        "nom_moa", "code_installation_amont", "nom_installation_amont",
        "conformite_limites_bact_prelevement", "conformite_limites_pc_prelevement",
        "conformite_references_bact_prelevement", "conformite_references_pc_prelevement",
        "conclusion_conformite_prelevement", "run_id",
    ),
    "fact_analyses_eau": (
        "cle_analyse", "code_prelevement", "code_parametre", "code_parametre_se",
        "code_parametre_cas", "libelle_parametre", "code_type_parametre", "code_lieu_analyse",
        "code_commune", "reference_analyse", "resultat_alphanumerique", "resultat_numerique",
        "statut_resultat", "valeur_numerique", "seuil", "code_unite", "libelle_unite",
        "limite_qualite_parametre", "reference_qualite_parametre", "run_id",
    ),
    "prelevement_reseau": ("code_prelevement", "code_reseau", "nom_reseau", "debit"),
}
JEU_SOURCE = {  # table SQLite → jeu de la zone nettoyée
    "prelevements": "prelevements",
    "fact_analyses_eau": "analyses",
    "prelevement_reseau": "prelevement_reseau",
}
CLES = {
    "prelevements": ("code_prelevement",),
    "fact_analyses_eau": ("cle_analyse",),
    "prelevement_reseau": ("code_prelevement", "code_reseau"),
}
_FENETRE = ("SELECT code_prelevement FROM prelevements "
            "WHERE code_departement = ? AND date_jour BETWEEN ? AND ?")


class ChargementIncoherent(RuntimeError):
    """La base ne contient pas, après chargement, le volume du lot validé."""


def connecter(base: Path) -> sqlite3.Connection:
    base.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(base, isolation_level=None)  # transactions explicites
    conn.execute("PRAGMA foreign_keys = ON")
    conn.executescript((SQL_DIR / "schema.sql").read_text(encoding="utf-8"))
    _migrer(conn)
    return conn


def _migrer(conn: sqlite3.Connection) -> None:
    """Ajoute aux bases existantes les colonnes apparues après leur création."""
    colonnes = {r[1] for r in conn.execute("PRAGMA table_info(run_audit)")}
    if "source_donnees" not in colonnes:
        conn.execute("ALTER TABLE run_audit ADD COLUMN source_donnees TEXT")


def _vers_sqlite(v):
    """Dates Parquet → texte ISO 8601 (format des colonnes TEXT de schema.sql)."""
    if isinstance(v, datetime):
        return v.isoformat(timespec="seconds")
    if isinstance(v, date):
        return v.isoformat()
    return v


def _upsert(conn: sqlite3.Connection, table: str, lignes: list[dict]) -> None:
    cols, cles = COLONNES[table], CLES[table]
    maj = ", ".join(f"{c} = excluded.{c}" for c in cols if c not in cles)
    conflit = f"DO UPDATE SET {maj}" if maj else "DO NOTHING"
    conn.executemany(
        f"INSERT INTO {table} ({', '.join(cols)}) VALUES ({', '.join('?' * len(cols))}) "
        f"ON CONFLICT ({', '.join(cles)}) {conflit}",
        ([_vers_sqlite(l.get(c)) for c in cols] for l in lignes),
    )


def _args_fenetre(p: Perimetre) -> tuple[str, str, str]:
    return p.code_departement, p.date_min.isoformat(), p.date_max.isoformat()


def _purger_fenetre(conn: sqlite3.Connection, p: Perimetre) -> None:
    args = _args_fenetre(p)
    conn.execute(f"DELETE FROM fact_analyses_eau WHERE code_prelevement IN ({_FENETRE})", args)
    conn.execute(f"DELETE FROM prelevement_reseau WHERE code_prelevement IN ({_FENETRE})", args)
    conn.execute(f"DELETE FROM prelevements WHERE code_prelevement IN ({_FENETRE})", args)
    conn.execute("DELETE FROM rejets WHERE code_departement = ? AND date_min = ? AND date_max = ?",
                 args)


def compter_fenetre(conn: sqlite3.Connection, p: Perimetre) -> dict:
    """Volumes présents en base pour la fenêtre du périmètre."""
    args = _args_fenetre(p)
    un = lambda sql: conn.execute(sql, args).fetchone()[0]  # noqa: E731
    return {
        "nb_analyses": un(f"SELECT COUNT(*) FROM fact_analyses_eau "
                          f"WHERE code_prelevement IN ({_FENETRE})"),
        "nb_prelevements": un(f"SELECT COUNT(*) FROM ({_FENETRE})"),
        "nb_liens_reseau": un(f"SELECT COUNT(*) FROM prelevement_reseau "
                              f"WHERE code_prelevement IN ({_FENETRE})"),
        "nb_rejets": un("SELECT COUNT(*) FROM rejets "
                        "WHERE code_departement = ? AND date_min = ? AND date_max = ?"),
    }


def charger_lot(
    dossier_nettoye: str,
    perimetre: Perimetre = PERIMETRE,
    base: Path = STOCKAGE.base_sqlite,
) -> dict:
    """Charge un lot validé ; renvoie les volumes présents en base après chargement."""
    dossier = Path(dossier_nettoye)
    resume = json.loads((dossier / RESUME).read_text(encoding="utf-8"))
    rapport = json.loads((dossier / RAPPORT).read_text(encoding="utf-8"))
    if rapport["statut"] != "accepte":
        raise RuntimeError(f"Lot {dossier} non validé par les contrôles qualité")

    run_id = resume["run_id"]
    jeux = {t: lire_jeu(dossier / FICHIERS[j]) for t, j in JEU_SOURCE.items()}
    for t in ("prelevements", "fact_analyses_eau"):
        for l in jeux[t]:
            l["run_id"] = run_id
    rejets = lire_jeu(dossier / FICHIERS["rejets"])
    attendu = {"nb_analyses": len(jeux["fact_analyses_eau"]),
               "nb_prelevements": len(jeux["prelevements"]),
               "nb_liens_reseau": len(jeux["prelevement_reseau"]),
               "nb_rejets": len(rejets)}

    conn = connecter(base)
    try:
        conn.execute("BEGIN IMMEDIATE")
        _purger_fenetre(conn, perimetre)
        _upsert(conn, "prelevements", jeux["prelevements"])
        _upsert(conn, "fact_analyses_eau", jeux["fact_analyses_eau"])
        _upsert(conn, "prelevement_reseau", jeux["prelevement_reseau"])
        conn.executemany(
            "INSERT INTO rejets VALUES (?, ?, ?, ?, ?, ?)",
            ((run_id, *_args_fenetre(perimetre), r["motif"], r["ligne_brute"]) for r in rejets),
        )
        en_base = compter_fenetre(conn, perimetre)
        if en_base != attendu:
            raise ChargementIncoherent(f"attendu {attendu}, en base {en_base}")
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()
    (dossier / BILAN_CHARGEMENT).write_text(json.dumps(en_base, indent=2), encoding="utf-8")
    log.info("Chargé dans %s : %s", base, en_base)
    return en_base
