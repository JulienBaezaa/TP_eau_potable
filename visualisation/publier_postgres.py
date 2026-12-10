"""Recopie la base SQLite du pipeline dans PostgreSQL, pour la visualisation déployée.

Le pipeline Airflow reste sur SQLite (data/eau_potable.db). Ce script en publie une
copie complète dans PostgreSQL (tables, clés primaires, index et vues), en une seule
transaction : la visualisation voit l'ancienne version jusqu'au COMMIT, puis la
nouvelle, jamais un état intermédiaire.

Usage, depuis la racine du dépôt :

    DATABASE_URL='postgresql://...' .venv/bin/python visualisation/publier_postgres.py

Options : --base pour une autre base SQLite. L'URL n'est jamais affichée (mot de passe).
Dépendance : psycopg (visualisation/requirements.txt).
"""

from __future__ import annotations

import argparse
import os
import sqlite3
import sys
from pathlib import Path

import psycopg
from psycopg import sql

RACINE = Path(__file__).resolve().parents[1]
BASE_PAR_DEFAUT = RACINE / "data" / "eau_potable.db"

# Types déclarés dans SQLite -> types PostgreSQL
TYPES = {"INTEGER": "BIGINT", "REAL": "DOUBLE PRECISION", "TEXT": "TEXT"}


def objets(conn: sqlite3.Connection, type_objet: str) -> list[tuple[str, str]]:
    """(nom, SQL de création) des tables, vues ou index créés par le pipeline."""
    return conn.execute(
        "SELECT name, sql FROM sqlite_master"
        " WHERE type = ? AND sql IS NOT NULL AND name NOT LIKE 'sqlite_%' ORDER BY name",
        (type_objet,),
    ).fetchall()


def type_colonne(conn: sqlite3.Connection, table: str, colonne: str, declare: str) -> str:
    """Type PostgreSQL d'une colonne.

    Les tables d'agrégats sont créées par CREATE TABLE ... AS SELECT : leurs colonnes
    n'ont pas de type déclaré. On le déduit alors des valeurs réellement stockées.
    """
    if declare.upper() in TYPES:
        return TYPES[declare.upper()]
    stockes = {
        t
        for (t,) in conn.execute(
            f'SELECT DISTINCT typeof("{colonne}") FROM "{table}" WHERE "{colonne}" IS NOT NULL'
        )
    }
    if stockes <= {"integer"}:
        return "BIGINT"
    if stockes <= {"integer", "real"}:
        return "DOUBLE PRECISION"
    return "TEXT"


def creer_table(src: sqlite3.Connection, dst: psycopg.Connection, table: str) -> list[str]:
    infos = src.execute(f'PRAGMA table_info("{table}")').fetchall()
    colonnes = [ligne[1] for ligne in infos]
    definitions = [
        sql.SQL("{} {}").format(
            sql.Identifier(nom), sql.SQL(type_colonne(src, table, nom, declare))
        )
        for _, nom, declare, *_ in infos
    ]
    cle = [ligne[1] for ligne in sorted(infos, key=lambda ligne: ligne[5]) if ligne[5]]
    if cle:
        definitions.append(
            sql.SQL("PRIMARY KEY ({})").format(sql.SQL(", ").join(map(sql.Identifier, cle)))
        )
    dst.execute(
        sql.SQL("CREATE TABLE {} ({})").format(
            sql.Identifier(table), sql.SQL(", ").join(definitions)
        )
    )
    return colonnes


def copier_lignes(
    src: sqlite3.Connection, dst: psycopg.Connection, table: str, colonnes: list[str]
) -> int:
    """COPY en flux : rapide, même vers une base distante."""
    liste = ", ".join(f'"{c}"' for c in colonnes)
    copie = sql.SQL("COPY {} ({}) FROM STDIN").format(
        sql.Identifier(table), sql.SQL(", ").join(map(sql.Identifier, colonnes))
    )
    n = 0
    with dst.cursor() as cur, cur.copy(copie) as flux:
        for ligne in src.execute(f'SELECT {liste} FROM "{table}"'):
            flux.write_row(ligne)
            n += 1
    return n


def publier(base: Path, url: str) -> dict[str, int]:
    src = sqlite3.connect(f"{base.resolve().as_uri()}?mode=ro", uri=True)
    try:
        tables = objets(src, "table")
        vues = objets(src, "view")
        index = objets(src, "index")
        comptes: dict[str, int] = {}
        # Une seule transaction : en cas d'erreur, rien n'est modifié côté PostgreSQL
        with psycopg.connect(url) as dst, dst.transaction():
            for nom, _ in vues:
                dst.execute(sql.SQL("DROP VIEW IF EXISTS {} CASCADE").format(sql.Identifier(nom)))
            for nom, _ in tables:
                dst.execute(
                    sql.SQL("DROP TABLE IF EXISTS {} CASCADE").format(sql.Identifier(nom))
                )
            for nom, _ in tables:
                colonnes = creer_table(src, dst, nom)
                comptes[nom] = copier_lignes(src, dst, nom, colonnes)
            # Index et vues du schéma SQLite : leur SQL est standard, rejoué tel quel
            for _, ddl in index:
                dst.execute(ddl)
            for _, ddl in vues:
                dst.execute(ddl)
            # Contrôle avant COMMIT : mêmes volumes des deux côtés
            for nom, attendu in comptes.items():
                (obtenu,) = dst.execute(
                    sql.SQL("SELECT COUNT(*) FROM {}").format(sql.Identifier(nom))
                ).fetchone()
                if obtenu != attendu:
                    raise RuntimeError(f"{nom} : {obtenu} lignes au lieu de {attendu}")
        return comptes
    finally:
        src.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--base", type=Path, default=BASE_PAR_DEFAUT, help="base SQLite source")
    args = parser.parse_args()

    url = os.environ.get("DATABASE_URL")
    if not url:
        print("Variable DATABASE_URL absente (URL externe de la base Render).", file=sys.stderr)
        return 1
    if not args.base.is_file():
        print(f"Base introuvable : {args.base}. Lance d'abord le DAG.", file=sys.stderr)
        return 1

    comptes = publier(args.base, url)
    for nom, n in comptes.items():
        print(f"  {nom:<25} {n:>7} lignes")
    print(f"Publié dans PostgreSQL : {len(comptes)} tables.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
