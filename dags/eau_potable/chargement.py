"""Chargement idempotent de la zone nettoyée dans SQLite.

En une transaction : upsert des dimensions, suppression des faits de la fenêtre,
insertion du lot. Un échec fait un rollback."""

from __future__ import annotations

import json
import logging
import re
import sqlite3
from datetime import date, datetime
from pathlib import Path

from eau_potable.config import PERIMETRE, STOCKAGE, Perimetre
from eau_potable.nettoyage import COLONNES as COLONNES_JEU
from eau_potable.nettoyage import FICHIERS, RESUME, lire_jeu
from eau_potable.qualite import RAPPORT

log = logging.getLogger(__name__)

SQL_DIR = Path(__file__).with_name("sql")
BILAN_CHARGEMENT = "chargement.json"

# Table SQLite → jeu de la zone nettoyée. Ordre = ordre d'insertion (clés étrangères).
JEU_SOURCE = {
    "dim_station": "stations",
    "dim_parametre": "parametres",
    "fact_prelevement": "prelevements",
    "fact_mesure": "mesures",
    "prelevement_reseau": "prelevement_reseau",
}
COLONNES = {table: COLONNES_JEU[jeu] for table, jeu in JEU_SOURCE.items()}
COLONNES["fact_prelevement"] += ("run_id",)
COLONNES["fact_mesure"] += ("run_id",)
CLES = {
    "dim_station": ("code_station",),
    "dim_parametre": ("code_parametre",),
    "fact_prelevement": ("code_prelevement",),
    "fact_mesure": ("cle_analyse",),
    "prelevement_reseau": ("code_prelevement", "code_reseau"),
}
_FENETRE = ("SELECT p.code_prelevement FROM fact_prelevement p "
            "JOIN dim_station s USING (code_station) "
            "WHERE s.code_departement = ? AND p.date_jour BETWEEN ? AND ?")
# Tables de l'ancien modèle (avant l'étoile) : supprimées à la 1re connexion. Ce sont des
# données dérivées, reconstruites depuis la zone nettoyée au chargement suivant.
_TABLES_OBSOLETES = ("fact_analyses_eau", "prelevement_reseau", "prelevements",
                     "agg_qualite_commune", "agg_parametres")


class ChargementIncoherent(RuntimeError):
    """La base ne contient pas, après chargement, le volume du lot validé."""


def connecter(base: Path) -> sqlite3.Connection:
    base.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(base, isolation_level=None)  # transactions explicites
    conn.execute("PRAGMA foreign_keys = ON")
    _migrer_modele_etoile(conn)
    schema = (SQL_DIR / "schema.sql").read_text(encoding="utf-8")
    conn.executescript(schema)
    _migrer(conn)
    if _reconstruire_si_contrainte_ancienne(conn, "fact_prelevement", "'NR'", schema):
        conn.executescript(schema)  # index et vues supprimés avec l'ancienne table
    return conn


def _migrer_modele_etoile(conn: sqlite3.Connection) -> None:
    """Base créée avec l'ancien modèle (table « prelevements ») : on supprime ses tables."""
    tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    if "prelevements" in tables:
        log.warning("Ancien modèle détecté : suppression de %s", ", ".join(_TABLES_OBSOLETES))
        conn.execute("PRAGMA foreign_keys = OFF")
        for t in _TABLES_OBSOLETES:
            conn.execute(f"DROP TABLE IF EXISTS {t}")
        conn.execute("PRAGMA foreign_keys = ON")


def _migrer(conn: sqlite3.Connection) -> None:
    """Ajoute aux bases existantes les colonnes apparues après leur création."""
    colonnes = {r[1] for r in conn.execute("PRAGMA table_info(run_audit)")}
    if "source_donnees" not in colonnes:
        conn.execute("ALTER TABLE run_audit ADD COLUMN source_donnees TEXT")
    # « debit » texte (« 70 % ») remplacé par « debit_pct » numérique.
    colonnes = {r[1] for r in conn.execute("PRAGMA table_info(prelevement_reseau)")}
    if "debit" in colonnes:
        conn.execute("ALTER TABLE prelevement_reseau ADD COLUMN debit_pct REAL")
        conn.execute("UPDATE prelevement_reseau "
                     "SET debit_pct = CAST(TRIM(REPLACE(debit, '%', '')) AS REAL) "
                     "WHERE debit IS NOT NULL")
        conn.execute("ALTER TABLE prelevement_reseau DROP COLUMN debit")


def _reconstruire_si_contrainte_ancienne(conn: sqlite3.Connection, table: str,
                                         marqueur: str, schema: str) -> bool:
    """Reconstruit une table dont les CHECK sont anciens (SQLite ne sait pas les modifier).

    Procédure SQLite : nouvelle table, copie, suppression, renommage, clés étrangères
    coupées le temps de l'opération ; les vues sont supprimées puis recréées."""
    (ddl,) = conn.execute("SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?",
                          (table,)).fetchone()
    if marqueur in ddl:
        return False
    log.warning("Contraintes de %s mises à jour (%s) : reconstruction", table, marqueur)
    creation = re.search(rf"CREATE TABLE IF NOT EXISTS {table} \(.*?\n\);", schema, re.S)
    colonnes = ", ".join(r[1] for r in conn.execute(f"PRAGMA table_info({table})"))
    conn.execute("PRAGMA foreign_keys = OFF")
    try:
        conn.execute("BEGIN IMMEDIATE")
        for (vue,) in conn.execute("SELECT name FROM sqlite_master WHERE type = 'view'").fetchall():
            conn.execute(f"DROP VIEW {vue}")
        conn.execute(creation.group(0).replace(f"EXISTS {table} (", f"EXISTS {table}_neuf ("))
        conn.execute(f"INSERT INTO {table}_neuf ({colonnes}) SELECT {colonnes} FROM {table}")
        conn.execute(f"DROP TABLE {table}")
        conn.execute(f"ALTER TABLE {table}_neuf RENAME TO {table}")
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
    finally:
        conn.execute("PRAGMA foreign_keys = ON")
    return True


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
    for table in ("fact_mesure", "prelevement_reseau", "fact_prelevement"):  # enfants d'abord
        conn.execute(f"DELETE FROM {table} WHERE code_prelevement IN ({_FENETRE})", args)
    conn.execute("DELETE FROM rejets WHERE code_departement = ? AND date_min = ? AND date_max = ?",
                 args)


def compter_fenetre(conn: sqlite3.Connection, p: Perimetre) -> dict:
    """Volumes présents en base pour la fenêtre du périmètre."""
    args = _args_fenetre(p)
    un = lambda sql: conn.execute(sql, args).fetchone()[0]  # noqa: E731
    mesures = f"FROM fact_mesure WHERE code_prelevement IN ({_FENETRE})"
    return {
        "nb_analyses": un(f"SELECT COUNT(*) {mesures}"),
        "nb_prelevements": un(f"SELECT COUNT(*) FROM ({_FENETRE})"),
        "nb_stations": un(f"SELECT COUNT(DISTINCT code_station) FROM fact_prelevement "
                          f"WHERE code_prelevement IN ({_FENETRE})"),
        "nb_parametres": un(f"SELECT COUNT(DISTINCT code_parametre) {mesures}"),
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
    for t in ("fact_prelevement", "fact_mesure"):
        for l in jeux[t]:
            l["run_id"] = run_id
    rejets = lire_jeu(dossier / FICHIERS["rejets"])
    attendu = {"nb_analyses": len(jeux["fact_mesure"]),
               "nb_prelevements": len(jeux["fact_prelevement"]),
               "nb_stations": len(jeux["dim_station"]),
               "nb_parametres": len(jeux["dim_parametre"]),
               "nb_liens_reseau": len(jeux["prelevement_reseau"]),
               "nb_rejets": len(rejets)}

    conn = connecter(base)
    try:
        conn.execute("BEGIN IMMEDIATE")
        _purger_fenetre(conn, perimetre)
        for table in JEU_SOURCE:  # dimensions, puis faits (clés étrangères)
            _upsert(conn, table, jeux[table])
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
