"""Exploration manuelle de l'API Hub'Eau « Qualité de l'eau potable » (jalon 1).

Objectif : comprendre la source AVANT d'écrire le DAG. Le script
  1. teste la disponibilité de l'endpoint et lit les métadonnées de pagination ;
  2. sauvegarde un petit exemple de réponse brute dans data_sample/ ;
  3. récupère l'intégralité du périmètre (pagination complète, avec retries) ;
  4. profile les données : volumétrie, valeurs manquantes, unités, champs de
     conformité, unicité des clés candidates, cohérence des dates ;
  5. écrit les statistiques dans docs/exploration_stats.json.

Les résultats sont commentés dans docs/01_source_donnees.md.

Usage (depuis la racine du projet) :
    python exploration/explore_api.py            # utilise le cache s'il existe
    python exploration/explore_api.py --refresh  # force un nouveau téléchargement

Le téléchargement complet (~70 000 lignes, ~100 Mo de JSON) est mis en cache
dans exploration/.cache/ : ce dossier est exclu de Git (.gitignore).
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "dags"))

from eau_potable.config import (  # noqa: E402
    HTTP_OK,
    HTTP_RETRYABLE,
    PERIMETRE,
    SOURCE,
    valider_perimetre,
)

CACHE_DIR = ROOT / "exploration" / ".cache"
SAMPLE_DIR = ROOT / "data_sample"
DOCS_DIR = ROOT / "docs"

log = logging.getLogger("exploration")


# --------------------------------------------------------------------------- #
# Accès HTTP
# --------------------------------------------------------------------------- #
def get_page(session: requests.Session, params: dict) -> requests.Response:
    """GET avec délai maximal et retries exponentiels sur erreurs transitoires.

    Les erreurs 4xx (hors 429) signalent une requête invalide : elles échouent
    immédiatement, réessayer ne changerait rien.
    """
    for tentative in range(1, SOURCE.max_retries + 1):
        try:
            resp = session.get(SOURCE.url, params=params, timeout=SOURCE.timeout_s)
        except (requests.ConnectionError, requests.Timeout) as exc:
            erreur = f"{type(exc).__name__}: {exc}"
        else:
            if resp.status_code in HTTP_OK:
                return resp
            if resp.status_code not in HTTP_RETRYABLE:
                raise RuntimeError(
                    f"HTTP {resp.status_code} non réessayable pour {resp.url} : "
                    f"{resp.text[:300]}"
                )
            erreur = f"HTTP {resp.status_code}"
        attente = SOURCE.backoff_s * 2 ** (tentative - 1)
        log.warning(
            "Tentative %d/%d échouée (%s), nouvel essai dans %.0fs",
            tentative, SOURCE.max_retries, erreur, attente,
        )
        time.sleep(attente)
    raise RuntimeError(f"Source indisponible après {SOURCE.max_retries} tentatives")


# --------------------------------------------------------------------------- #
# Étape 1-2 : appel unitaire et échantillon
# --------------------------------------------------------------------------- #
def sauver_echantillon(session: requests.Session) -> dict:
    """Appel avec size=5 : on conserve la réponse brute complète + les en-têtes."""
    params = {**PERIMETRE.as_api_params(), "size": 5, "page": 1}
    resp = get_page(session, params)
    body = resp.json()
    echantillon = {
        "_documentation": (
            "Réponse brute de l'API Hub'Eau conservée pour la documentation "
            "(jalon 1). Seules 5 lignes sont stockées volontairement."
        ),
        "requete": {"url": SOURCE.url, "params": params},
        "date_appel_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "http_status": resp.status_code,
        "en_tetes_utiles": {
            k: resp.headers.get(k) for k in ("Content-Type", "Link") if k in resp.headers
        },
        "reponse": body,
    }
    SAMPLE_DIR.mkdir(exist_ok=True)
    out = SAMPLE_DIR / "exemple_reponse_api.json"
    out.write_text(json.dumps(echantillon, ensure_ascii=False, indent=2), encoding="utf-8")
    log.info("Échantillon brut écrit dans %s (HTTP %s, count=%s)",
             out.relative_to(ROOT), resp.status_code, body["count"])
    return echantillon


# --------------------------------------------------------------------------- #
# Étape 3 : extraction complète paginée
# --------------------------------------------------------------------------- #
def extraire_tout(session: requests.Session, refresh: bool) -> tuple[list[dict], dict]:
    cache = CACHE_DIR / (
        f"resultats_dis_{PERIMETRE.code_departement}_"
        f"{PERIMETRE.date_min}_{PERIMETRE.date_max}.json"
    )
    if cache.exists() and not refresh:
        log.info("Lecture du cache %s", cache.relative_to(ROOT))
        contenu = json.loads(cache.read_text(encoding="utf-8"))
        return contenu["data"], contenu["meta"]

    lignes: list[dict] = []
    pages_meta = []
    page = 1
    count_initial = None
    t0 = time.monotonic()
    while True:
        params = {**PERIMETRE.as_api_params(), "size": SOURCE.page_size, "page": page}
        resp = get_page(session, params)
        body = resp.json()
        if count_initial is None:
            count_initial = body["count"]
        pages_meta.append({
            "page": page,
            "http_status": resp.status_code,
            "nb_lignes": len(body["data"]),
            "count": body["count"],
            "next_present": body["next"] is not None,
        })
        lignes.extend(body["data"])
        log.info("Page %d : %d lignes (HTTP %s, cumul %d/%d)",
                 page, len(body["data"]), resp.status_code, len(lignes), body["count"])
        # Condition d'arrêt : le champ « next » vaut null sur la dernière page.
        # Garde-fou : une page vide arrête aussi la boucle (évite une boucle infinie).
        if body["next"] is None or not body["data"]:
            break
        page += 1

    meta = {
        "count_annonce": count_initial,
        "nb_pages": len(pages_meta),
        "pages": pages_meta,
        "duree_s": round(time.monotonic() - t0, 1),
        "date_extraction_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    cache.write_text(json.dumps({"meta": meta, "data": lignes}, ensure_ascii=False),
                     encoding="utf-8")
    return lignes, meta


# --------------------------------------------------------------------------- #
# Étape 4 : profilage
# --------------------------------------------------------------------------- #
def taux(n: int, total: int) -> float:
    return round(100 * n / total, 2) if total else 0.0


def est_vide(v) -> bool:
    return v is None or (isinstance(v, str) and v.strip() == "") or v == []


def unicite(lignes: list[dict], champs: tuple[str, ...]) -> dict:
    compteur = Counter(tuple(l.get(c) for c in champs) for l in lignes)
    doublons = {k: n for k, n in compteur.items() if n > 1}
    return {
        "cle": list(champs),
        "nb_cles_distinctes": len(compteur),
        "nb_lignes": len(lignes),
        "unique": not doublons,
        "nb_cles_en_doublon": len(doublons),
        "nb_lignes_concernees": sum(doublons.values()),
        "exemple": [list(k) for k in list(doublons)[:3]],
    }


def profiler(lignes: list[dict], meta: dict) -> dict:
    total = len(lignes)
    colonnes = sorted({c for l in lignes for c in l})

    # --- Valeurs manquantes et cardinalité par colonne
    profil_colonnes = {}
    for col in colonnes:
        valeurs = [l.get(col) for l in lignes]
        nb_vides = sum(est_vide(v) for v in valeurs)
        hashables = [json.dumps(v, ensure_ascii=False, sort_keys=True) for v in valeurs]
        profil_colonnes[col] = {
            "taux_manquant_pct": taux(nb_vides, total),
            "nb_distinct": len(set(hashables)),
            "types": sorted({type(v).__name__ for v in valeurs}),
        }

    # --- Champs catégoriels : distribution complète
    categoriels = [
        "conformite_limites_bact_prelevement", "conformite_limites_pc_prelevement",
        "conformite_references_bact_prelevement", "conformite_references_pc_prelevement",
        "code_type_parametre", "code_lieu_analyse", "code_departement",
    ]
    distributions = {
        c: dict(Counter(str(l.get(c)) for l in lignes).most_common()) for c in categoriels
    }
    distributions["conclusion_conformite_prelevement"] = dict(
        Counter(str(l.get("conclusion_conformite_prelevement")) for l in lignes).most_common(10)
    )

    # --- Unités
    unites = Counter((l.get("code_unite"), l.get("libelle_unite")) for l in lignes)
    code_unite_multi_libelle = defaultdict(set)
    for (code, lib) in unites:
        code_unite_multi_libelle[code].add(lib)

    # --- Résultats : numérique vs alphanumérique
    res_num_null = sum(l.get("resultat_numerique") is None for l in lignes)
    res_alpha_null = sum(est_vide(l.get("resultat_alphanumerique")) for l in lignes)
    inf_seuil = [l for l in lignes if str(l.get("resultat_alphanumerique") or "").startswith("<")]
    sup_seuil = [l for l in lignes if str(l.get("resultat_alphanumerique") or "").startswith(">")]
    num_zero_alpha_texte = [
        l for l in lignes
        if l.get("resultat_numerique") == 0
        and not str(l.get("resultat_alphanumerique") or "").replace(",", ".")
        .lstrip("<>").strip().replace(".", "", 1).isdigit()
    ]
    num_present_sans_unite = sum(
        l.get("resultat_numerique") is not None and est_vide(l.get("code_unite"))
        for l in lignes
    )
    exemples_alpha = Counter(
        l["resultat_alphanumerique"] for l in num_zero_alpha_texte
    ).most_common(10)
    exemples_inf = Counter(
        (l["resultat_alphanumerique"], l.get("resultat_numerique")) for l in inf_seuil
    ).most_common(5)

    # --- Limites / références de qualité publiées
    avec_limite = sum(not est_vide(l.get("limite_qualite_parametre")) for l in lignes)
    avec_reference = sum(not est_vide(l.get("reference_qualite_parametre")) for l in lignes)
    exemples_limites = Counter(
        (l.get("libelle_parametre"), l.get("limite_qualite_parametre"))
        for l in lignes if not est_vide(l.get("limite_qualite_parametre"))
    ).most_common(8)

    # --- Dates
    dates = [l.get("date_prelevement") for l in lignes]
    dates_invalides = []
    dates_parsees = []
    for d in dates:
        try:
            dates_parsees.append(datetime.fromisoformat(d.replace("Z", "+00:00")))
        except (AttributeError, ValueError):
            dates_invalides.append(d)
    hors_fenetre = [
        d for d in dates_parsees
        if not PERIMETRE.date_min <= d.date() <= PERIMETRE.date_max
    ]
    par_mois = Counter(d.strftime("%Y-%m") for d in dates_parsees)

    # --- Réseaux (champ imbriqué)
    nb_reseaux = Counter(len(l.get("reseaux") or []) for l in lignes)

    # --- Grain et clés candidates
    cles = [
        ("code_prelevement",),
        ("code_prelevement", "code_parametre"),
        ("code_prelevement", "code_parametre", "code_lieu_analyse"),
        ("code_prelevement", "code_parametre", "code_commune"),
        ("code_prelevement", "code_parametre", "code_lieu_analyse", "code_commune"),
    ]
    unicite_cles = [unicite(lignes, k) for k in cles]

    # Lignes strictement identiques (tous champs)
    exact = Counter(json.dumps(l, sort_keys=True, ensure_ascii=False) for l in lignes)
    doublons_exacts = sum(n - 1 for n in exact.values() if n > 1)

    # Un prélèvement est-il rattaché à plusieurs communes ?
    communes_par_prel = defaultdict(set)
    params_par_prel = defaultdict(set)
    conformite_par_prel = defaultdict(set)
    dates_par_prel = defaultdict(set)
    for l in lignes:
        p = l.get("code_prelevement")
        communes_par_prel[p].add(l.get("code_commune"))
        params_par_prel[p].add(l.get("code_parametre"))
        conformite_par_prel[p].add((
            l.get("conformite_limites_bact_prelevement"),
            l.get("conformite_limites_pc_prelevement"),
            l.get("conformite_references_bact_prelevement"),
            l.get("conformite_references_pc_prelevement"),
        ))
        dates_par_prel[p].add(l.get("date_prelevement"))
    nb_prel = len(communes_par_prel)
    prel_multi_communes = {p: c for p, c in communes_par_prel.items() if len(c) > 1}
    nb_param_par_prel = sorted(len(v) for v in params_par_prel.values())

    # Code paramètre ↔ libellé : relation 1-1 ?
    libelles_par_code = defaultdict(set)
    for l in lignes:
        libelles_par_code[l.get("code_parametre")].add(l.get("libelle_parametre"))

    # --- Paramètres mesurés à la fois sur le terrain (T) et au labo (L)
    lieux_par_prel_param = defaultdict(set)
    for l in lignes:
        lieux_par_prel_param[(l["code_prelevement"], l["code_parametre"])].add(
            l["code_lieu_analyse"])
    params_double_lieu = Counter(
        next(x["libelle_parametre"] for x in lignes if x["code_parametre"] == p)
        for (_, p), lieux in lieux_par_prel_param.items() if len(lieux) > 1
    )

    # --- reference_analyse vide ⇔ analyse terrain ? (affirmé par la doc)
    ref_vide_par_lieu = Counter(
        (l["code_lieu_analyse"], est_vide(l.get("reference_analyse"))) for l in lignes
    )

    # --- Conformité au grain PRÉLÈVEMENT (et non ligne) : 1 vote par prélèvement
    conf_prel = {}
    for l in lignes:
        conf_prel[l["code_prelevement"]] = (
            l.get("conformite_limites_bact_prelevement"),
            l.get("conformite_limites_pc_prelevement"),
            l.get("conformite_references_bact_prelevement"),
            l.get("conformite_references_pc_prelevement"),
        )
    noms_conf = ["limites_bact", "limites_pc", "references_bact", "references_pc"]
    conformite_grain_prelevement = {
        nom: dict(Counter(v[i] for v in conf_prel.values()).most_common())
        for i, nom in enumerate(noms_conf)
    }
    prel_non_conforme_limites = sum("N" in v[:2] for v in conf_prel.values())

    # --- Résultats numériques absents : que contient le texte ?
    exemples_num_null = Counter(
        (l["libelle_parametre"], l.get("resultat_alphanumerique"))
        for l in lignes if l.get("resultat_numerique") is None
    ).most_common(8)
    exemples_sup = Counter(
        (l["libelle_parametre"], l["resultat_alphanumerique"]) for l in sup_seuil
    ).most_common(5)

    return {
        "pagination_observee": {
            "statut_http_par_page": [p["http_status"] for p in meta.get("pages", [])],
            "next_null_sur_derniere_page": (
                not meta["pages"][-1]["next_present"] if meta.get("pages") else None
            ),
            "count_constant_entre_pages": len({p["count"] for p in meta.get("pages", [])}) == 1,
        },
        "parametres_mesures_terrain_et_labo": dict(params_double_lieu.most_common()),
        "reference_analyse_vide_par_lieu": {
            f"{lieu}_{'vide' if vide else 'renseignee'}": n
            for (lieu, vide), n in sorted(ref_vide_par_lieu.items())
        },
        "conformite_grain_prelevement": {
            "nb_prelevements": len(conf_prel),
            "distribution": conformite_grain_prelevement,
            "prelevements_non_conformes_limites_bact_ou_pc": prel_non_conforme_limites,
        },
        "resultats_complements": {
            "exemples_resultat_numerique_null": exemples_num_null,
            "exemples_superieurs_seuil": exemples_sup,
        },
        "perimetre": {
            "code_departement": PERIMETRE.code_departement,
            "nom_departement": PERIMETRE.nom_departement,
            "date_min": PERIMETRE.date_min.isoformat(),
            "date_max": PERIMETRE.date_max.isoformat(),
            "nb_jours": PERIMETRE.nb_jours,
        },
        "extraction": {k: v for k, v in meta.items() if k != "pages"},
        "volumetrie": {
            "nb_lignes_recues": total,
            "ecart_vs_count_annonce": total - meta["count_annonce"],
            "nb_colonnes": len(colonnes),
            "nb_prelevements": nb_prel,
            "nb_parametres_distincts": len(libelles_par_code),
            "nb_communes_distinctes": len({l.get("code_commune") for l in lignes}),
            "nb_lignes_par_mois": dict(sorted(par_mois.items())),
            "nb_parametres_par_prelevement": {
                "min": nb_param_par_prel[0],
                "mediane": nb_param_par_prel[len(nb_param_par_prel) // 2],
                "max": nb_param_par_prel[-1],
            },
        },
        "colonnes": profil_colonnes,
        "distributions_categorielles": distributions,
        "unites": {
            "nb_couples_code_libelle": len(unites),
            "top": [[c, lib, n] for (c, lib), n in unites.most_common(15)],
            "codes_avec_plusieurs_libelles": {
                c: sorted(map(str, libs)) for c, libs in code_unite_multi_libelle.items()
                if len(libs) > 1
            },
            "lignes_resultat_numerique_sans_unite": num_present_sans_unite,
        },
        "resultats": {
            "resultat_numerique_null_pct": taux(res_num_null, total),
            "resultat_alphanumerique_vide_pct": taux(res_alpha_null, total),
            "nb_resultats_inferieurs_seuil": len(inf_seuil),
            "nb_resultats_superieurs_seuil": len(sup_seuil),
            "exemples_inferieurs_seuil_(alpha,num)": exemples_inf,
            "nb_numerique_0_avec_texte_qualitatif": len(num_zero_alpha_texte),
            "exemples_texte_qualitatif": exemples_alpha,
        },
        "limites_references_qualite": {
            "lignes_avec_limite_qualite_pct": taux(avec_limite, total),
            "lignes_avec_reference_qualite_pct": taux(avec_reference, total),
            "exemples_limites": [[p, lim, n] for (p, lim), n in exemples_limites],
        },
        "dates": {
            "min": min(dates_parsees).isoformat() if dates_parsees else None,
            "max": max(dates_parsees).isoformat() if dates_parsees else None,
            "nb_invalides": len(dates_invalides),
            "nb_hors_fenetre": len(hors_fenetre),
        },
        "reseaux": {
            "distribution_nb_reseaux_par_ligne": dict(sorted(nb_reseaux.items())),
        },
        "cles_candidates": unicite_cles,
        "doublons_exacts_toutes_colonnes": doublons_exacts,
        "coherence_prelevement": {
            "prelevements_multi_communes": len(prel_multi_communes),
            "prelevements_multi_communes_pct": taux(len(prel_multi_communes), nb_prel),
            "exemple_multi_communes": {
                p: sorted(c) for p, c in list(prel_multi_communes.items())[:2]
            },
            "prelevements_conformite_non_constante": sum(
                len(v) > 1 for v in conformite_par_prel.values()
            ),
            "prelevements_date_non_constante": sum(
                len(v) > 1 for v in dates_par_prel.values()
            ),
        },
        "codes_parametre_multi_libelles": {
            c: sorted(map(str, l)) for c, l in libelles_par_code.items() if len(l) > 1
        },
    }


# --------------------------------------------------------------------------- #
def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--refresh", action="store_true", help="ignorer le cache")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    valider_perimetre()
    log.info("Périmètre : département %s (%s), du %s au %s (%d jours)",
             PERIMETRE.code_departement, PERIMETRE.nom_departement,
             PERIMETRE.date_min, PERIMETRE.date_max, PERIMETRE.nb_jours)

    with requests.Session() as session:
        session.headers["User-Agent"] = "tp-airflow-qualite-eau/1.0 (exploration)"
        sauver_echantillon(session)
        lignes, meta = extraire_tout(session, refresh=args.refresh)

    stats = profiler(lignes, meta)
    DOCS_DIR.mkdir(exist_ok=True)
    out = DOCS_DIR / "exploration_stats.json"
    out.write_text(json.dumps(stats, ensure_ascii=False, indent=2, default=str),
                   encoding="utf-8")
    log.info("Statistiques écrites dans %s", out.relative_to(ROOT))

    v = stats["volumetrie"]
    log.info("Synthèse : %d lignes, %d prélèvements, %d paramètres, %d communes",
             v["nb_lignes_recues"], v["nb_prelevements"],
             v["nb_parametres_distincts"], v["nb_communes_distinctes"])
    for c in stats["cles_candidates"]:
        log.info("Clé %-75s unique=%s (%d clés en doublon)",
                 "+".join(c["cle"]), c["unique"], c["nb_cles_en_doublon"])


if __name__ == "__main__":
    main()
