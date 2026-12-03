"""Tâche « construire les agrégats » : (re)calcule les tables agg_* en SQL.

Chaque fichier sql/agregats/*.sql reconstruit une table agrégée à partir des
tables détaillées. Tous les fichiers passent dans une seule transaction : soit
tous les agrégats sont à jour, soit aucun ne change.
"""

from __future__ import annotations

import logging
from pathlib import Path

from eau_potable.chargement import SQL_DIR, connecter
from eau_potable.config import STOCKAGE

log = logging.getLogger(__name__)

AGREGATS_DIR = SQL_DIR / "agregats"


def construire_agregats(base: Path = STOCKAGE.base_sqlite,
                        dossier_sql: Path = AGREGATS_DIR) -> dict[str, int]:
    """Exécute les scripts d'agrégats ; échoue si une table produite est vide."""
    fichiers = sorted(dossier_sql.glob("*.sql"))
    script = "\n".join(f.read_text(encoding="utf-8") for f in fichiers)
    tables = [f.stem.split("_", 1)[1] for f in fichiers]  # « 01_agg_x » → « agg_x »
    conn = connecter(base)
    try:
        conn.executescript(f"BEGIN IMMEDIATE;\n{script}\nCOMMIT;")
        volumes = {t: conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] for t in tables}
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()
    vides = [t for t, n in volumes.items() if n == 0]
    if vides:
        raise RuntimeError(f"Tables agrégées vides : {', '.join(vides)}")
    log.info("Agrégats construits : %s", volumes)
    return volumes
