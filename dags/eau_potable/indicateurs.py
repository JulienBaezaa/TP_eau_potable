"""Tâche « publier les indicateurs » : (re)calcule les tables ind_* en SQL.

Chaque fichier sql/indicateurs/*.sql reconstruit une table d'indicateurs à
partir des tables chargées. Ajouter un indicateur = ajouter un fichier SQL
(partie 4), sans toucher au DAG. Tous les fichiers passent dans une seule
transaction : soit tous les indicateurs sont à jour, soit aucun ne change.
"""

from __future__ import annotations

import logging
from pathlib import Path

from eau_potable.chargement import SQL_DIR, connecter
from eau_potable.config import STOCKAGE

log = logging.getLogger(__name__)

INDICATEURS_DIR = SQL_DIR / "indicateurs"


def publier_indicateurs(base: Path = STOCKAGE.base_sqlite,
                        dossier_sql: Path = INDICATEURS_DIR) -> list[str]:
    fichiers = sorted(dossier_sql.glob("*.sql"))
    script = "\n".join(f.read_text(encoding="utf-8") for f in fichiers)
    conn = connecter(base)
    try:
        conn.executescript(f"BEGIN IMMEDIATE;\n{script}\nCOMMIT;")
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()
    noms = [f.stem for f in fichiers]
    log.info("Indicateurs publiés : %s", ", ".join(noms))
    return noms
