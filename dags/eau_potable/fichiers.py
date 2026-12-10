"""Lecture et écriture des fichiers des zones : JSON, fichiers et dossiers atomiques."""

from __future__ import annotations

import json
import shutil
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path


def lire_json(chemin: Path):
    return json.loads(chemin.read_text(encoding="utf-8"))


def ecrire_json(chemin: Path, contenu, indent: int | None = 2) -> None:
    """Écriture atomique (fichier .tmp puis renommage) : un lecteur ne voit jamais un
    fichier à moitié écrit."""
    tmp = chemin.with_name(chemin.name + ".tmp")
    tmp.write_text(json.dumps(contenu, ensure_ascii=False, indent=indent) + "\n",
                   encoding="utf-8")
    tmp.replace(chemin)


@contextmanager
def dossier_atomique(cible: Path) -> Iterator[Path]:
    """Fournit un dossier .tmp vide, qui remplace `cible` si le bloc se termine sans erreur.

    Une relance repart donc d'un dossier vide, sans fichier laissé par une tentative
    précédente, et un échec en cours d'écriture laisse `cible` intact."""
    tmp = cible.with_name(cible.name + ".tmp")
    shutil.rmtree(tmp, ignore_errors=True)
    tmp.mkdir(parents=True)
    yield tmp
    shutil.rmtree(cible, ignore_errors=True)
    tmp.rename(cible)
