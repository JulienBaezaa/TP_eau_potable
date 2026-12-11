"""Récupère les contours des communes d'un département pour la carte de la visualisation.

Source : API Découpage administratif (geo.api.gouv.fr), contours officiels IGN/INSEE.
Le fichier est simplifié (Douglas-Peucker + arrondi des coordonnées) puis versionné
dans visualisation/carte/ : l'application déployée ne dépend donc d'aucune API externe.

Usage, depuis la racine du dépôt (à relancer seulement si on change de département) :

    python visualisation/recuperer_carte.py            # EAU_CODE_DEPARTEMENT, 35 par défaut
    python visualisation/recuperer_carte.py --departement 29

Aucune dépendance hors bibliothèque standard.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import urllib.request
from pathlib import Path

DOSSIER = Path(__file__).resolve().parent / "carte"
URL = (
    "https://geo.api.gouv.fr/departements/{dep}/communes"
    "?format=geojson&geometry=contour&fields=code,nom"
)
# ~0,001° ≈ 80 m, moins d'un pixel à l'échelle d'un département : taille divisée par ~15
TOLERANCE = 0.001
DECIMALES = 5


def distance_segment(p: list[float], a: list[float], b: list[float]) -> float:
    """Distance du point p au segment [a, b] (en degrés, suffisant pour simplifier)."""
    (x, y), (x1, y1), (x2, y2) = p, a, b
    dx, dy = x2 - x1, y2 - y1
    if dx == dy == 0:
        return math.hypot(x - x1, y - y1)
    t = max(0.0, min(1.0, ((x - x1) * dx + (y - y1) * dy) / (dx * dx + dy * dy)))
    return math.hypot(x - (x1 + t * dx), y - (y1 + t * dy))


def simplifier(points: list[list[float]], tolerance: float) -> list[list[float]]:
    """Douglas-Peucker itératif (pas de récursion profonde sur les longs contours)."""
    if len(points) < 3:
        return points
    garder = [False] * len(points)
    garder[0] = garder[-1] = True
    pile = [(0, len(points) - 1)]
    while pile:
        debut, fin = pile.pop()
        indice, ecart = 0, 0.0
        for i in range(debut + 1, fin):
            d = distance_segment(points[i], points[debut], points[fin])
            if d > ecart:
                indice, ecart = i, d
        if ecart > tolerance:
            garder[indice] = True
            pile += [(debut, indice), (indice, fin)]
    return [p for p, g in zip(points, garder, strict=True) if g]


def simplifier_anneau(anneau: list[list[float]]) -> list[list[float]]:
    """Un anneau de polygone doit rester fermé et garder au moins 4 points."""
    reduit = simplifier(anneau, TOLERANCE)
    if len(reduit) < 4:
        reduit = anneau
    return [[round(x, DECIMALES), round(y, DECIMALES)] for x, y in reduit]


def simplifier_geometrie(geometrie: dict) -> dict:
    if geometrie["type"] == "Polygon":
        polygones = [geometrie["coordinates"]]
    else:  # MultiPolygon
        polygones = geometrie["coordinates"]
    reduits = [[simplifier_anneau(anneau) for anneau in polygone] for polygone in polygones]
    if geometrie["type"] == "Polygon":
        return {"type": "Polygon", "coordinates": reduits[0]}
    return {"type": "MultiPolygon", "coordinates": reduits}


def main() -> None:
    analyseur = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    analyseur.add_argument(
        "--departement", default=os.environ.get("EAU_CODE_DEPARTEMENT", "35")
    )
    dep = analyseur.parse_args().departement

    requete = urllib.request.Request(
        URL.format(dep=dep), headers={"User-Agent": "tp-eau-potable"}
    )
    with urllib.request.urlopen(requete, timeout=60) as reponse:
        source = json.load(reponse)

    features = [
        {
            "type": "Feature",
            "properties": {"code": f["properties"]["code"], "nom": f["properties"]["nom"]},
            "geometry": simplifier_geometrie(f["geometry"]),
        }
        for f in source["features"]
    ]
    DOSSIER.mkdir(exist_ok=True)
    sortie = DOSSIER / f"communes_{dep}.geojson"
    sortie.write_text(
        json.dumps({"type": "FeatureCollection", "features": features}, separators=(",", ":")),
        encoding="utf-8",
    )
    print(f"{len(features)} communes -> {sortie} ({sortie.stat().st_size / 1024:.0f} Ko)")


if __name__ == "__main__":
    main()
