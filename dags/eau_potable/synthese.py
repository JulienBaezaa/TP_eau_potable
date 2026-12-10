"""Partie 4 : export de synthèse (publier_synthese) et requête de validation finale
(valider_resultats).

L'export répond aux 7 indicateurs obligatoires et aux 2 questions choisies, pour la
fenêtre du périmètre uniquement. Il est calculé sur les tables détaillées de la base
finale (vues v_prelevements et v_mesures), et chaque indicateur porte sa définition,
son dénominateur et ses limites.

Conventions (identiques au notebook) :
* une analyse = une ligne de fact_mesure ;
* un contrôle = un prélèvement (fact_prelevement) ;
* taux de conformité = prélèvements conformes (C ou D) / prélèvements évalués (C, D ou N).
  « S » (sans objet) et vide sont exclus du dénominateur.

valider_resultats relit la base finale et l'export, affiche un tableau de synthèse
dans les logs et échoue si le résultat est vide ou incohérent.
"""

from __future__ import annotations

import csv
import json
import logging
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

from eau_potable.chargement import compter_fenetre, connecter
from eau_potable.config import PERIMETRE, STOCKAGE, Perimetre
from eau_potable.extraction import identifiant_lot

log = logging.getLogger(__name__)

SYNTHESE = "synthese.json"
COMMUNES_CSV = "synthese_communes.csv"
VALIDATION = "validation.json"
TOP = 10
MIN_PRELEVEMENTS_DISTRIBUTEUR = 20

# Filtre de la fenêtre, valable sur v_prelevements comme sur v_mesures.
_F = "code_departement = :dep AND date_jour BETWEEN :dmin AND :dmax"

CONFORMITES = {
    "limites_bact": "conformite_limites_bact_prelevement",
    "limites_pc": "conformite_limites_pc_prelevement",
    "references_bact": "conformite_references_bact_prelevement",
    "references_pc": "conformite_references_pc_prelevement",
}

_NB_ANALYSES = ("(SELECT code_prelevement, COUNT(*) AS nb FROM fact_mesure "
                "GROUP BY code_prelevement)")
_NC_LIMITES = ("COALESCE('N' IN (conformite_limites_bact_prelevement, "
               "conformite_limites_pc_prelevement), 0)")

SQL = {
    "volumes": f"""
        SELECT (SELECT COUNT(*) FROM v_mesures WHERE {_F}) AS nb_analyses,
               (SELECT COUNT(*) FROM v_prelevements WHERE {_F}) AS nb_prelevements,
               (SELECT MIN(date_jour) FROM v_prelevements WHERE {_F}) AS premier_prelevement,
               (SELECT MAX(date_jour) FROM v_prelevements WHERE {_F}) AS dernier_prelevement""",
    "couverture": f"""
        SELECT (SELECT COUNT(DISTINCT code_commune) FROM v_prelevements WHERE {_F})
                   AS nb_communes,
               (SELECT COUNT(DISTINCT code_station) FROM v_prelevements WHERE {_F})
                   AS nb_stations,
               (SELECT COUNT(DISTINCT code_parametre) FROM v_mesures WHERE {_F})
                   AS nb_parametres,
               (SELECT COUNT(DISTINCT code_parametre) FROM v_mesures
                 WHERE {_F} AND code_type_parametre = 'O') AS nb_parametres_qualitatifs,
               (SELECT COUNT(*) FROM (SELECT code_commune FROM v_prelevements WHERE {_F}
                                      GROUP BY code_commune HAVING COUNT(*) = 1))
                   AS nb_communes_un_seul_prelevement""",
    "conformite": " UNION ALL ".join(f"""
        SELECT '{nom}' AS indicateur,
               SUM(COALESCE({col} = 'C', 0)) AS nb_c, SUM(COALESCE({col} = 'D', 0)) AS nb_d,
               SUM(COALESCE({col} = 'N', 0)) AS nb_n, SUM(COALESCE({col} = 'S', 0)) AS nb_s,
               SUM({col} IS NULL OR {col} = '') AS nb_vide,
               SUM(COALESCE({col} IN ('C', 'D', 'N'), 0)) AS nb_evalues,
               ROUND(100.0 * SUM(COALESCE({col} IN ('C', 'D'), 0))
                     / NULLIF(SUM(COALESCE({col} IN ('C', 'D', 'N'), 0)), 0), 2)
                   AS taux_conformite_pct
        FROM v_prelevements WHERE {_F}""" for nom, col in CONFORMITES.items()),
    "communes": f"""
        SELECT p.code_commune, MAX(p.nom_commune) AS nom_commune,
               COUNT(*) AS nb_prelevements, SUM(a.nb) AS nb_analyses,
               SUM({_NC_LIMITES}) AS nb_prelevements_nc_limites,
               SUM(COALESCE(p.conformite_references_pc_prelevement = 'N', 0))
                   AS nb_prelevements_nc_references_pc
        FROM v_prelevements p JOIN {_NB_ANALYSES} a USING (code_prelevement)
        WHERE {_F}
        GROUP BY p.code_commune
        ORDER BY nb_prelevements DESC, nb_analyses DESC, p.code_commune""",
    "parametres": f"""
        SELECT code_parametre, MAX(libelle_parametre) AS libelle_parametre,
               COUNT(*) AS nb_analyses, COUNT(DISTINCT code_prelevement) AS nb_prelevements,
               COUNT(DISTINCT code_commune) AS nb_communes,
               ROUND(100.0 * SUM(statut_resultat = 'quantifie') / COUNT(*), 2)
                   AS taux_quantification_pct
        FROM v_mesures WHERE {_F}
        GROUP BY code_parametre
        ORDER BY nb_analyses DESC, code_parametre LIMIT {TOP}""",
    "mois": f"""
        SELECT p.mois, COUNT(*) AS nb_prelevements, SUM(a.nb) AS nb_analyses,
               SUM({_NC_LIMITES}) AS nb_prelevements_nc_limites
        FROM v_prelevements p JOIN {_NB_ANALYSES} a USING (code_prelevement)
        WHERE {_F}
        GROUP BY p.mois ORDER BY p.mois""",
    "limites": f"""
        SELECT 'resultat_inferieur_seuil' AS anomalie, COUNT(*) AS nb, 'analyses' AS unite
          FROM v_mesures WHERE {_F} AND statut_resultat = 'inferieur_seuil'
        UNION ALL SELECT 'resultat_qualitatif', COUNT(*), 'analyses'
          FROM v_mesures WHERE {_F} AND statut_resultat = 'qualitatif'
        UNION ALL SELECT 'analyse_non_mesuree', COUNT(*), 'analyses'
          FROM v_mesures WHERE {_F} AND statut_resultat = 'non_mesure'
        UNION ALL SELECT 'denombrement_sature', COUNT(*), 'analyses'
          FROM v_mesures WHERE {_F} AND statut_resultat = 'superieur_seuil'
        UNION ALL SELECT 'resultat_non_interprete', COUNT(*), 'analyses'
          FROM v_mesures WHERE {_F} AND statut_resultat = 'inconnu'
        UNION ALL SELECT 'parametre_sans_limite_publiee', COUNT(*), 'analyses'
          FROM v_mesures WHERE {_F} AND limite_qualite_parametre IS NULL
        UNION ALL SELECT 'prelevement_sans_bacteriologie', COUNT(*), 'prelevements'
          FROM v_prelevements WHERE {_F} AND conformite_limites_bact_prelevement = 'S'
        UNION ALL SELECT 'ligne_rejetee_au_nettoyage', COUNT(*), 'lignes brutes'
          FROM rejets WHERE code_departement = :dep AND date_min = :dmin AND date_max = :dmax""",
    "question_a": f"""
        SELECT code_prelevement, date_jour, code_commune, nom_commune, nom_distributeur,
               conformite_limites_bact_prelevement AS limites_bact,
               conformite_limites_pc_prelevement AS limites_pc,
               conclusion_conformite_prelevement AS conclusion_ars
        FROM v_prelevements
        WHERE {_F} AND 'N' IN (conformite_limites_bact_prelevement,
                               conformite_limites_pc_prelevement)
        ORDER BY date_jour, code_prelevement""",
    "question_b": f"""
        SELECT nom_distributeur, COUNT(*) AS nb_prelevements,
               SUM(COALESCE(conformite_references_pc_prelevement IN ('C', 'D', 'N'), 0))
                   AS nb_evalues,
               SUM(COALESCE(conformite_references_pc_prelevement = 'N', 0)) AS nb_non_conformes,
               ROUND(100.0 * SUM(COALESCE(conformite_references_pc_prelevement = 'N', 0))
                     / NULLIF(SUM(COALESCE(conformite_references_pc_prelevement
                                           IN ('C', 'D', 'N'), 0)), 0), 2) AS taux_nc_pct
        FROM v_prelevements WHERE {_F}
        GROUP BY nom_distributeur HAVING COUNT(*) >= {MIN_PRELEVEMENTS_DISTRIBUTEUR}
        ORDER BY taux_nc_pct DESC, nom_distributeur""",
}

# Cohérence interne de la base finale, à l'échelle du département : les tables agrégées
# (agg_*) doivent retomber exactement sur les tables détaillées.
SQL_COHERENCE = """
    SELECT
      (SELECT COUNT(*) FROM fact_mesure m JOIN dim_station s USING (code_station)
        WHERE s.code_departement = :dep) AS analyses_detail,
      (SELECT COALESCE(SUM(nb_analyses), 0) FROM agg_qualite_commune
        WHERE code_departement = :dep AND type_periode = 'total') AS analyses_agg_communes,
      (SELECT COALESCE(SUM(nb_analyses), 0) FROM agg_parametres
        WHERE code_departement = :dep AND type_periode = 'total') AS analyses_agg_parametres,
      (SELECT COUNT(*) FROM fact_prelevement p JOIN dim_station s USING (code_station)
        WHERE s.code_departement = :dep) AS prelevements_detail,
      (SELECT COALESCE(SUM(nb_prelevements), 0) FROM agg_qualite_commune
        WHERE code_departement = :dep AND type_periode = 'total') AS prelevements_agg_communes,
      (SELECT COALESCE(SUM(nb_prelevements), 0) FROM agg_qualite_commune
        WHERE code_departement = :dep AND type_periode = 'mois') AS prelevements_agg_mois,
      (SELECT COUNT(*) FROM agg_qualite_commune
        WHERE code_departement = :dep AND (
              taux_conformite_limites_bact_pct NOT BETWEEN 0 AND 100
           OR taux_conformite_limites_pc_pct NOT BETWEEN 0 AND 100
           OR taux_conformite_references_bact_pct NOT BETWEEN 0 AND 100
           OR taux_conformite_references_pc_pct NOT BETWEEN 0 AND 100))
          AS taux_hors_bornes
"""

DEFINITIONS = {
    "i1_volumes": {
        "question": "Combien d'analyses ont été réalisées sur le territoire et la période ?",
        "definition": "analyse = un résultat d'un paramètre sur un prélèvement (fact_mesure)",
        "limites": "La source publie avec au moins 2 mois de retard : le dernier mois peut "
                   "être incomplet. Une analyse « < seuil » est comptée : elle a été réalisée.",
    },
    "i2_couverture": {
        "question": "Combien de communes et de paramètres distincts sont couverts ?",
        "definition": "commune couverte = au moins un prélèvement sur la période",
        "limites": "Une commune absente n'a pas été contrôlée sur la période : ce n'est ni "
                   "une commune sans eau ni une commune sans risque. Les communes avec un "
                   "seul prélèvement ont un taux de conformité de 0 % ou 100 % par "
                   "construction.",
    },
    "i3_conformite": {
        "question": "Quelle est la répartition des informations de conformité disponibles ?",
        "definition": "décision de l'ARS au grain prélèvement : C conforme, D dérogation, "
                      "N non conforme, S sans objet",
        "denominateur": "prélèvements évalués (C, D ou N) ; S et vide exclus ; D compté "
                        "conforme",
        "limites": "Limites de qualité (sanitaires) et références de qualité (fonctionnement "
                   "des installations) ne doivent pas être mélangées. La source ne dit pas "
                   "quel paramètre a causé un N.",
    },
    "i4_communes": {
        "question": "Quelles communes présentent le plus grand nombre de contrôles ?",
        "definition": "contrôle = prélèvement ; commune = commune de la station de "
                      "prélèvement",
        "limites": "Le nombre de contrôles suit le plan réglementaire (population desservie, "
                   "débit), pas la qualité de l'eau. Liste complète dans "
                   f"{COMMUNES_CSV}.",
    },
    "i5_parametres": {
        "question": "Quels paramètres sont les plus fréquemment analysés ?",
        "definition": "nombre d'analyses par paramètre (code SISE-Eaux)",
        "denominateur": "taux de quantification = résultats quantifiés / analyses du paramètre",
        "limites": "Le pH est compté deux fois par visite (terrain et laboratoire). Les "
                   "seuils de quantification varient selon le laboratoire.",
    },
    "i6_mois": {
        "question": "Comment le nombre de contrôles évolue-t-il au fil des mois ?",
        "definition": "prélèvements et analyses par mois du prélèvement (heure locale)",
        "limites": "Le nombre d'analyses dépend du type de prélèvement (routine ~30, bilan "
                   "complet jusqu'à 381) ; le dernier mois peut être incomplet.",
    },
    "i7_limites": {
        "question": "Quelles données manquantes ou anomalies limitent l'interprétation ?",
        "definition": "volumes concernés par chaque limite (unité précisée par ligne)",
        "limites": "La source code 0 en numérique les résultats « < seuil » : une moyenne "
                   "sur resultat_numerique serait fausse. Pas de population desservie, pas de "
                   "code du point de surveillance, pas de suites données aux non-conformités.",
    },
    "question_a": {
        "question": "Quels prélèvements sont non conformes aux limites de qualité, et "
                    "pourquoi ?",
        "definition": "prélèvements avec N en limites bactériologiques ou "
                      "physico-chimiques ; motif = conclusion de l'ARS",
        "limites": "Ne dit rien de la durée de la non-conformité ni des recontrôles.",
    },
    "question_b": {
        "question": "La conformité aux références physico-chimiques varie-t-elle selon le "
                    "distributeur ?",
        "definition": f"distributeurs avec au moins {MIN_PRELEVEMENTS_DISTRIBUTEUR} "
                      "prélèvements",
        "denominateur": "prélèvements évalués (C, D ou N) en références physico-chimiques",
        "limites": "Un écart peut venir de la ressource (eau naturellement agressive) ou "
                   "de faibles effectifs : c'est un signal à creuser, pas un classement.",
    },
}


class ResultatsIncoherents(RuntimeError):
    """La requête de validation finale renvoie un résultat vide ou incohérent."""


def _params(p: Perimetre) -> dict[str, str]:
    return {"dep": p.code_departement, "dmin": p.date_min.isoformat(),
            "dmax": p.date_max.isoformat()}


def _lignes(conn: sqlite3.Connection, sql: str, params: dict) -> list[dict]:
    cur = conn.execute(sql, params)
    noms = [d[0] for d in cur.description]
    return [dict(zip(noms, ligne, strict=True)) for ligne in cur.fetchall()]


def _ecrire(chemin: Path, contenu: str) -> None:
    """Écriture atomique : un lecteur ne voit jamais un fichier à moitié écrit."""
    tmp = chemin.with_name(chemin.name + ".tmp")
    tmp.write_text(contenu, encoding="utf-8")
    tmp.replace(chemin)


def calculer_synthese(conn: sqlite3.Connection, perimetre: Perimetre) -> dict:
    params = _params(perimetre)
    r = {nom: _lignes(conn, sql, params) for nom, sql in SQL.items()}
    volumes = r["volumes"][0]
    nb_p = volumes["nb_prelevements"]
    volumes["analyses_par_prelevement"] = round(volumes["nb_analyses"] / nb_p, 1) if nb_p else None
    resultats = {
        "i1_volumes": volumes,
        "i2_couverture": r["couverture"][0],
        "i3_conformite": r["conformite"],
        "i4_communes": {"top": r["communes"][:TOP], "nb_communes": len(r["communes"])},
        "i5_parametres": r["parametres"],
        "i6_mois": r["mois"],
        "i7_limites": r["limites"],
        "question_a": r["question_a"],
        "question_b": r["question_b"],
    }
    return {
        "indicateurs": {k: {**DEFINITIONS[k], "resultat": v} for k, v in resultats.items()},
        "communes": r["communes"],
    }


def publier_synthese(
    run_id: str,
    perimetre: Perimetre = PERIMETRE,
    base: Path = STOCKAGE.base_sqlite,
    zone_exports: Path = STOCKAGE.zone_exports,
) -> str:
    """Écrit synthese.json et synthese_communes.csv ; renvoie le dossier de l'export."""
    conn = connecter(base)
    try:
        calcul = calculer_synthese(conn, perimetre)
    finally:
        conn.close()

    dossier = zone_exports / identifiant_lot(perimetre, run_id)
    dossier.mkdir(parents=True, exist_ok=True)
    synthese = {
        "run_id": run_id,
        "genere_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "perimetre": {"code_departement": perimetre.code_departement,
                      "nom_departement": perimetre.nom_departement,
                      "date_min": perimetre.date_min.isoformat(),
                      "date_max": perimetre.date_max.isoformat()},
        "source": "API Hub'Eau qualite_eau_potable/resultats_dis, base " + base.name,
        "conventions": {
            "analyse": "une ligne de fact_mesure (un paramètre mesuré sur un prélèvement)",
            "controle": "un prélèvement (une visite sur le terrain, plusieurs analyses)",
            "taux_conformite": "prélèvements C ou D / prélèvements évalués (C, D ou N)",
        },
        "indicateurs": calcul["indicateurs"],
    }
    _ecrire(dossier / SYNTHESE, json.dumps(synthese, ensure_ascii=False, indent=2) + "\n")

    communes = calcul["communes"]
    colonnes = list(communes[0]) if communes else ["code_commune", "nom_commune",
                                                   "nb_prelevements", "nb_analyses"]
    tmp = dossier / (COMMUNES_CSV + ".tmp")
    with tmp.open("w", encoding="utf-8", newline="") as f:
        ecrivain = csv.DictWriter(f, fieldnames=colonnes, delimiter=";")
        ecrivain.writeheader()
        ecrivain.writerows(communes)
    tmp.replace(dossier / COMMUNES_CSV)

    log.info("Synthèse publiée dans %s (%d communes)", dossier, len(communes))
    return str(dossier)


def _tableau(controles: list[dict]) -> str:
    largeur = max(len(c["nom"]) for c in controles)
    lignes = [f"{'contrôle':<{largeur}}  {'attendu':>10}  {'obtenu':>10}  résultat"]
    for c in controles:
        lignes.append(f"{c['nom']:<{largeur}}  {c['attendu']!s:>10}  {c['obtenu']!s:>10}  "
                      f"{'OK' if c['ok'] else 'ÉCHEC'}")
    return "\n".join(lignes)


def valider_resultats(
    dossier_export: str,
    perimetre: Perimetre = PERIMETRE,
    base: Path = STOCKAGE.base_sqlite,
) -> dict:
    """Requête finale sur la base : log d'un résumé, échec si vide ou incohérent."""
    dossier = Path(dossier_export)
    conn = connecter(base)
    try:
        fenetre = compter_fenetre(conn, perimetre)
        gold = _lignes(conn, SQL_COHERENCE, _params(perimetre))[0]
    finally:
        conn.close()

    synthese = json.loads((dossier / SYNTHESE).read_text(encoding="utf-8"))["indicateurs"]
    with (dossier / COMMUNES_CSV).open(encoding="utf-8", newline="") as f:
        communes = list(csv.DictReader(f, delimiter=";"))
    i1 = synthese["i1_volumes"]["resultat"]
    nb_a, nb_p = fenetre["nb_analyses"], fenetre["nb_prelevements"]

    def controle(nom: str, attendu, obtenu) -> dict:
        return {"nom": nom, "attendu": attendu, "obtenu": obtenu, "ok": attendu == obtenu}

    controles = [
        {"nom": "analyses_fenetre_non_vide", "attendu": "> 0", "obtenu": nb_a, "ok": nb_a > 0},
        {"nom": "prelevements_fenetre_non_vide", "attendu": "> 0", "obtenu": nb_p,
         "ok": nb_p > 0},
        controle("export_i1_analyses = base", nb_a, i1["nb_analyses"]),
        controle("export_i1_prelevements = base", nb_p, i1["nb_prelevements"]),
        controle("export_csv_communes = i2", synthese["i2_couverture"]["resultat"]["nb_communes"],
                 len(communes)),
        controle("export_csv_somme_prelevements", nb_p,
                 sum(int(c["nb_prelevements"]) for c in communes)),
        controle("export_i6_somme_prelevements", nb_p,
                 sum(m["nb_prelevements"] for m in synthese["i6_mois"]["resultat"])),
        controle("agg_communes_analyses = detail", gold["analyses_detail"],
                 gold["analyses_agg_communes"]),
        controle("agg_parametres_analyses = detail", gold["analyses_detail"],
                 gold["analyses_agg_parametres"]),
        controle("agg_communes_prelevements = detail", gold["prelevements_detail"],
                 gold["prelevements_agg_communes"]),
        controle("agg_mois_prelevements = detail", gold["prelevements_detail"],
                 gold["prelevements_agg_mois"]),
        controle("agg_taux_hors_0_100", 0, gold["taux_hors_bornes"]),
    ]
    echecs = [c["nom"] for c in controles if not c["ok"]]
    resultat = {
        "statut": "echec" if echecs else "valide",
        "nb_analyses": nb_a,
        "nb_prelevements": nb_p,
        "nb_communes": len(communes),
        "commune_la_plus_controlee": communes[0]["nom_commune"] if communes else None,
        "controles": controles,
    }
    _ecrire(dossier / VALIDATION, json.dumps(resultat, ensure_ascii=False, indent=2) + "\n")

    log.info(
        "Validation finale (%s, %s → %s) : %d analyses, %d prélèvements, %d communes, "
        "commune la plus contrôlée : %s\n%s",
        perimetre.code_departement, perimetre.date_min, perimetre.date_max, nb_a, nb_p,
        len(communes), resultat["commune_la_plus_controlee"], _tableau(controles),
    )
    if echecs:
        raise ResultatsIncoherents(f"Validation finale en échec : {', '.join(echecs)}")
    return {k: v for k, v in resultat.items() if k != "controles"}
