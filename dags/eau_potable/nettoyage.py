"""Zone brute → zone nettoyée en Parquet typé (transformations : docs/02_pipeline.md §4)."""

from __future__ import annotations

import hashlib
import json
import logging
import re
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from eau_potable.config import PERIMETRE, STOCKAGE, Perimetre
from eau_potable.extraction import lire_lot_brut

log = logging.getLogger(__name__)

CHAMPS_CLE = ("code_prelevement", "code_parametre", "code_lieu_analyse", "code_commune")
CHAMPS_OBLIGATOIRES = CHAMPS_CLE + ("date_prelevement", "code_unite")

CHAMPS_CONFORMITE = (
    "conformite_limites_bact_prelevement", "conformite_limites_pc_prelevement",
    "conformite_references_bact_prelevement", "conformite_references_pc_prelevement",
    "conclusion_conformite_prelevement",
)
# Champs de la source au grain prélèvement : identiques sur toutes les lignes d'un prélèvement.
CHAMPS_PRELEVEMENT = (
    "code_prelevement", "code_departement", "nom_departement", "code_commune",
    "nom_commune", "nom_uge", "nom_distributeur", "nom_moa",
    "code_installation_amont", "nom_installation_amont", *CHAMPS_CONFORMITE,
)
CHAMPS_STATION = (
    "code_station", "type_station", "code_departement", "nom_departement",
    "code_commune", "nom_commune", "code_reseau", "nom_reseau",
    "code_installation", "nom_installation", "nom_uge", "nom_distributeur", "nom_moa",
)
# nom_reseau exclu de la vérification de stabilité : l'ARS renomme des UDI (21 stations
# sur le 35, S1 2026). La dimension garde le dernier libellé connu.
CHAMPS_STATION_STABLES = tuple(c for c in CHAMPS_STATION if c != "nom_reseau")
CHAMPS_PARAMETRE = (
    "code_parametre", "code_parametre_se", "code_parametre_cas", "libelle_parametre",
    "code_type_parametre", "limite_qualite_parametre", "reference_qualite_parametre",
)
CHAMPS_MESURE = (
    "cle_analyse", "code_prelevement", "code_station", "code_parametre", "date_jour",
    "code_lieu_analyse", "reference_analyse", "resultat_alphanumerique", "resultat_numerique",
    "statut_resultat", "valeur_numerique", "seuil", "code_unite", "libelle_unite",
)

FICHIERS = {
    "mesures": "mesures.parquet",
    "prelevements": "prelevements.parquet",
    "stations": "stations.parquet",
    "parametres": "parametres.parquet",
    "prelevement_reseau": "prelevement_reseau.parquet",
    "rejets": "rejets.parquet",
}
_TEXTE, _REEL = pa.string(), pa.float64()
_TYPES = {  # colonnes non textuelles ; toutes les autres sont des chaînes
    "resultat_numerique": _REEL,
    "valeur_numerique": _REEL,
    "seuil": _REEL,
    "debit_pct": _REEL,
    "date_prelevement": pa.timestamp("s"),  # heure locale, sans fuseau (le « Z » est décoratif)
    "date_jour": pa.date32(),
}
COLONNES = {
    "mesures": CHAMPS_MESURE,
    "prelevements": ("code_prelevement", "code_station", "date_prelevement", "date_jour",
                     "mois", *CHAMPS_CONFORMITE),
    "stations": CHAMPS_STATION,
    "parametres": CHAMPS_PARAMETRE,
    "prelevement_reseau": ("code_prelevement", "code_reseau", "nom_reseau", "debit_pct"),
    "rejets": ("motif", "ligne_brute"),
}
SCHEMAS = {
    jeu: pa.schema([(c, _TYPES.get(c, _TEXTE)) for c in colonnes])
    for jeu, colonnes in COLONNES.items()
}
RESUME = "resume.json"

STATUTS = ("quantifie", "inferieur_seuil", "superieur_seuil", "qualitatif", "non_mesure",
           "inconnu")
TYPES_STATION = ("reseau", "installation")
_NOMBRE = re.compile(r"-?\d+(?:[.,]\d+)?")
_ESPACES = re.compile(r"\s+")
_POURCENTAGE = re.compile(r"(\d+(?:[.,]\d+)?)\s*%")
_DECIMALE_POINT = re.compile(r"(?<=\d)\.(?=\d)")
# Ponctuation retirée pour comparer un mot au vocabulaire (le trait d'union reste).
_PONCTUATION = ".,;:!?()«»\"'’"
_ESPACE_AVANT_POINT = re.compile(r" +(?=[.,])")
_POINT_COLLE = re.compile(r"\.(?=[A-ZÀ-Ý])")  # « mesurés.Cependant » ; « 0.5 » épargné


def normaliser_texte(v):
    """Supprime les espaces parasites ; une chaîne vide devient None."""
    if isinstance(v, str):
        v = _ESPACES.sub(" ", v).strip()
        return v or None
    return v


def decimale_virgule(v: str | None) -> str | None:
    """« <=0.1 µg/L » → « <=0,1 µg/L » : la source mélange les deux séparateurs."""
    return _DECIMALE_POINT.sub(",", v) if v else v


def pourcentage(v: str | None) -> float | None:
    """« 70 % » → 70.0 ; None si absent ou illisible."""
    m = _POURCENTAGE.fullmatch(v) if v else None
    return float(m.group(1).replace(",", ".")) if m else None


def _coeur(mot: str) -> str:
    return mot.strip(_PONCTUATION).lower()


def reparer_mots_coupes(textes) -> dict[str, str]:
    """Recolle les mots coupés par un espace parasite ; renvoie {texte: texte réparé}.

    La conclusion ARS a été mise en forme à largeur fixe puis aplatie : un espace tombe
    au milieu des mots (« sui te », « prélèvem ent »). Le vocabulaire est celui du lot
    lui-même : « a b » devient « ab » si « ab » y figure et si « a » (ou « b ») n'est
    jamais qu'un fragment, c.-à-d. toujours collé à son voisin pour former un mot connu.
    Deux vrais mots voisins (« de la ») ne sont donc jamais soudés.
    """
    textes = sorted({t for t in textes if t})
    jetons = [t.split(" ") for t in textes]
    vocabulaire = {_coeur(m) for js in jetons for m in js}
    suivants, precedents = defaultdict(set), defaultdict(set)
    for js in jetons:
        for a, b in zip(js, js[1:], strict=False):
            suivants[_coeur(a)].add(_coeur(b))
            precedents[_coeur(b)].add(_coeur(a))

    def soudable(a: str, b: str) -> bool:
        if a[-1] in _PONCTUATION or b[0] in _PONCTUATION or _coeur(a + b) not in vocabulaire:
            return False
        ga, db = _coeur(a), _coeur(b)
        return (all(ga + s in vocabulaire for s in suivants[ga])
                or all(p + db in vocabulaire for p in precedents[db]))

    repares = {}
    for texte, js in zip(textes, jetons, strict=True):
        mots = [js[0]]
        for b in js[1:]:
            if soudable(mots[-1], b):
                mots[-1] += b
            else:
                mots.append(b)
        repare = _ESPACE_AVANT_POINT.sub("", " ".join(mots))
        repares[texte] = _POINT_COLLE.sub(". ", repare)
    return repares


def _nombre(texte: str) -> float | None:
    return float(texte.replace(",", ".")) if _NOMBRE.fullmatch(texte) else None


def interpreter_resultat(
    alpha: str | None, numerique: float | None, type_parametre: str | None
) -> tuple[str, float | None, float | None]:
    """Renvoie (statut_resultat, valeur_numerique, seuil) à partir du résultat texte."""
    if type_parametre == "O":
        return "qualitatif", None, None
    if alpha is None or alpha.upper() == "N.M.":
        return "non_mesure", None, None
    if alpha.startswith("<"):
        return "inferieur_seuil", None, _nombre(alpha[1:].strip())
    if alpha.startswith(">"):
        seuil = _nombre(alpha[1:].strip())
        return "superieur_seuil", seuil, seuil
    valeur = _nombre(alpha)
    if valeur is not None:
        return "quantifie", valeur, None
    return "inconnu", numerique, None


def cle_analyse(ligne: dict) -> str:
    brut = "|".join(str(ligne[c]) for c in CHAMPS_CLE)
    return hashlib.sha1(brut.encode("utf-8")).hexdigest()


def identifier_station(ligne: dict, reseaux: list[dict]) -> dict | None:
    """Code station = installation amont ou UDI, × commune ; None si indéterminable."""
    commun = {c: ligne.get(c) for c in ("code_departement", "nom_departement", "code_commune",
                                        "nom_commune", "nom_uge", "nom_distributeur",
                                        "nom_moa")}
    installation = ligne.get("code_installation_amont")
    if installation:
        return {**commun, "code_station": f"I:{installation}:{ligne['code_commune']}",
                "type_station": "installation", "code_reseau": None, "nom_reseau": None,
                "code_installation": installation,
                "nom_installation": ligne.get("nom_installation_amont")}
    codes = {normaliser_texte(r.get("code")): normaliser_texte(r.get("nom")) for r in reseaux}
    codes.pop(None, None)
    if len(codes) != 1:
        return None
    (code_reseau, nom_reseau), = codes.items()
    return {**commun, "code_station": f"R:{code_reseau}:{ligne['code_commune']}",
            "type_station": "reseau", "code_reseau": code_reseau, "nom_reseau": nom_reseau,
            "code_installation": None, "nom_installation": None}


DOUBLON_EXACT, DOUBLON_CONFLICTUEL = "doublon_exact", "doublon_conflictuel"
STATION_INDETERMINEE = "station_indeterminee"


def _motif_rejet(ligne: dict, perimetre: Perimetre) -> tuple[str | None, datetime | None]:
    manquants = [c for c in CHAMPS_OBLIGATOIRES if ligne.get(c) is None]
    if manquants:
        return f"champ_obligatoire_vide:{','.join(manquants)}", None
    if ligne.get("code_departement") != perimetre.code_departement:
        return "hors_departement", None
    try:
        quand = datetime.fromisoformat(ligne["date_prelevement"].removesuffix("Z"))
    except ValueError:
        return "date_invalide", None
    if not perimetre.date_min <= quand.date() <= perimetre.date_max:
        return "date_hors_fenetre", None
    return None, quand


class _Dimension:
    """Membres d'une dimension : dernière version connue (par date) + variantes observées."""

    def __init__(self, champs_stables: tuple[str, ...]):
        self.champs_stables = champs_stables
        self.membres: dict[str, tuple[datetime, dict]] = {}
        self.variantes: dict[str, set] = defaultdict(set)

    def observer(self, code: str, quand: datetime, attributs: dict) -> None:
        stables = {c: attributs.get(c) for c in self.champs_stables}
        self.variantes[code].add(json.dumps(stables, sort_keys=True, ensure_ascii=False))
        if code not in self.membres or quand >= self.membres[code][0]:
            self.membres[code] = (quand, attributs)

    def lignes(self) -> list[dict]:
        return [attributs for _, attributs in self.membres.values()]

    def instables(self) -> list[str]:
        return sorted(c for c, v in self.variantes.items() if len(v) > 1)


def nettoyer_lignes(lignes: list[dict], perimetre: Perimetre = PERIMETRE) -> dict:
    """Transforme les lignes brutes ; renvoie les jeux de la zone nettoyée + un résumé."""
    mesures, rejets = [], []
    prelevements: dict[str, dict] = {}
    variantes_prelevement: dict[str, set] = defaultdict(set)
    stations = _Dimension(CHAMPS_STATION_STABLES)
    parametres = _Dimension(CHAMPS_PARAMETRE)
    reseaux: dict[tuple[str, str], dict] = {}
    empreintes: dict[str, str] = {}  # cle_analyse → contenu de la 1re ligne retenue
    statuts: Counter = Counter()
    debits_illisibles: set[str] = set()  # texte de débit non converti en %

    def rejeter(motif: str, brute: dict) -> None:
        rejets.append({"motif": motif, "ligne_brute": json.dumps(brute, ensure_ascii=False)})

    for brute in lignes:
        ligne = {k: normaliser_texte(v) for k, v in brute.items()}
        motif, quand = _motif_rejet(ligne, perimetre)
        if motif:
            rejeter(motif, brute)
            continue
        station = identifier_station(ligne, brute.get("reseaux") or [])
        if station is None:
            rejeter(STATION_INDETERMINEE, brute)
            continue

        # Doublon de clé métier : la 1re occurrence est gardée, les suivantes sont rejetées.
        # Copie exacte (pagination qui a relu une ligne) : sans perte d'information.
        # Valeurs différentes : impossible de choisir la bonne, le contrôle qualité bloque.
        cle = cle_analyse(ligne)
        empreinte = json.dumps(ligne, sort_keys=True, ensure_ascii=False)
        if cle in empreintes:
            rejeter(DOUBLON_EXACT if empreintes[cle] == empreinte else DOUBLON_CONFLICTUEL,
                    brute)
            continue
        empreintes[cle] = empreinte

        statut, valeur, seuil = interpreter_resultat(
            ligne.get("resultat_alphanumerique"),
            ligne.get("resultat_numerique"),
            ligne.get("code_type_parametre"),
        )
        statuts[statut] += 1
        mesures.append({
            **{c: ligne.get(c) for c in CHAMPS_MESURE},
            "cle_analyse": cle,
            "code_station": station["code_station"],
            "date_jour": quand.date(),
            "statut_resultat": statut,
            "valeur_numerique": valeur,
            "seuil": seuil,
        })
        stations.observer(station["code_station"], quand, station)
        attributs_parametre = {c: ligne.get(c) for c in CHAMPS_PARAMETRE}
        for c in ("limite_qualite_parametre", "reference_qualite_parametre"):
            attributs_parametre[c] = decimale_virgule(attributs_parametre[c])
        parametres.observer(ligne["code_parametre"], quand, attributs_parametre)

        code = ligne["code_prelevement"]
        attributs = {c: ligne.get(c) for c in CHAMPS_PRELEVEMENT}
        variantes_prelevement[code].add(json.dumps(attributs, sort_keys=True))
        prelevements.setdefault(code, {
            **{c: ligne.get(c) for c in CHAMPS_CONFORMITE},
            "code_prelevement": code,
            "code_station": station["code_station"],
            "date_prelevement": quand.replace(microsecond=0),
            "date_jour": quand.date(),
            "mois": quand.strftime("%Y-%m"),
        })
        for r in brute.get("reseaux") or []:
            code_reseau = normaliser_texte(r.get("code"))
            if code_reseau and (code, code_reseau) not in reseaux:
                debit = normaliser_texte(r.get("debit"))
                debit_pct = pourcentage(debit)
                if debit and debit_pct is None:
                    debits_illisibles.add(debit)
                reseaux[(code, code_reseau)] = {
                    "code_prelevement": code,
                    "code_reseau": code_reseau,
                    "nom_reseau": normaliser_texte(r.get("nom")),
                    "debit_pct": debit_pct,
                }

    # Après la boucle : le vocabulaire de réparation est celui de tout le lot.
    conclusions = reparer_mots_coupes(
        p["conclusion_conformite_prelevement"] for p in prelevements.values())
    for p in prelevements.values():
        if p["conclusion_conformite_prelevement"]:
            p["conclusion_conformite_prelevement"] = conclusions[
                p["conclusion_conformite_prelevement"]]

    incoherents = sorted(c for c, v in variantes_prelevement.items() if len(v) > 1)
    stations_instables, parametres_instables = stations.instables(), parametres.instables()
    par_motif = Counter(r["motif"] for r in rejets)
    resume = {
        "nb_lignes_brutes": len(lignes),
        "nb_analyses": len(mesures),
        "nb_prelevements": len(prelevements),
        "nb_stations": len(stations.membres),
        "nb_parametres": len(parametres.membres),
        "nb_liens_reseau": len(reseaux),
        "nb_rejets": len(rejets),
        "rejets_par_motif": dict(par_motif),
        "nb_doublons_exacts": par_motif[DOUBLON_EXACT],
        "nb_doublons_conflictuels": par_motif[DOUBLON_CONFLICTUEL],
        "statuts_resultat": {s: statuts.get(s, 0) for s in STATUTS},
        "nb_conclusions_distinctes": len(conclusions),
        "nb_conclusions_reparees": sum(a != b for a, b in conclusions.items()),
        "debits_illisibles": sorted(debits_illisibles)[:20],
        "prelevements_attributs_incoherents": incoherents[:20],
        "nb_prelevements_attributs_incoherents": len(incoherents),
        "stations_attributs_variables": stations_instables[:20],
        "nb_stations_attributs_variables": len(stations_instables),
        "parametres_attributs_variables": parametres_instables[:20],
        "nb_parametres_attributs_variables": len(parametres_instables),
    }
    return {
        "mesures": mesures,
        "prelevements": list(prelevements.values()),
        "stations": stations.lignes(),
        "parametres": parametres.lignes(),
        "prelevement_reseau": list(reseaux.values()),
        "rejets": rejets,
        "resume": resume,
    }


def ecrire_jeu(chemin: Path, jeu: str, lignes: list[dict]) -> None:
    """Écrit un jeu en Parquet avec son schéma ; une valeur absente est un null typé."""
    table = pa.Table.from_pylist([{c: l.get(c) for c in COLONNES[jeu]} for l in lignes],
                                 schema=SCHEMAS[jeu])
    pq.write_table(table, chemin, compression="zstd")


def lire_jeu(chemin: Path) -> list[dict]:
    """Relit un Parquet de la zone nettoyée : types natifs (float, date, datetime, None)."""
    return pq.read_table(chemin).to_pylist()


def nettoyer_lot(
    dossier_brut: str,
    perimetre: Perimetre = PERIMETRE,
    zone_brute: Path = STOCKAGE.zone_brute,
    zone_nettoyee: Path = STOCKAGE.zone_nettoyee,
) -> str:
    """Nettoie un lot brut et l'écrit en zone nettoyée ; renvoie le dossier produit."""
    source = Path(dossier_brut)
    manifeste, lignes = lire_lot_brut(source)
    resultat = nettoyer_lignes(lignes, perimetre)

    cible = zone_nettoyee / source.relative_to(zone_brute)
    cible.mkdir(parents=True, exist_ok=True)
    for jeu, fichier in FICHIERS.items():
        ecrire_jeu(cible / fichier, jeu, resultat[jeu])
    resume = {**resultat["resume"], "run_id": manifeste["run_id"],
              "count_annonce": manifeste["count_annonce"], "lot_brut": str(source)}
    (cible / RESUME).write_text(json.dumps(resume, ensure_ascii=False, indent=2),
                                encoding="utf-8")
    log.info("Lot nettoyé : %d mesures, %d prélèvements, %d stations, %d paramètres, "
             "%d rejets %s", resume["nb_analyses"], resume["nb_prelevements"],
             resume["nb_stations"], resume["nb_parametres"], resume["nb_rejets"],
             resume["rejets_par_motif"])
    return str(cible)
