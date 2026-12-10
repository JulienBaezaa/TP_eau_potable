"""Consultation des données nettoyées (base SQLite).

Lancer depuis la racine du dépôt :

    .venv/bin/streamlit run visualisation/app.py
"""

from pathlib import Path

import altair as alt
import pandas as pd
import sqlite3
import streamlit as st

RACINE = Path(__file__).resolve().parents[1]
BASE = RACINE / "data" / "eau_potable.db"

STATUTS = {
    "inferieur_seuil": "< seuil",
    "quantifie": "Quantifié",
    "qualitatif": "Qualitatif",
    "non_mesure": "Non mesuré",
    "superieur_seuil": "> seuil",
}


@st.cache_data(show_spinner=False)
def lire(requete: str, params: tuple = ()) -> pd.DataFrame:
    with sqlite3.connect(BASE) as connexion:
        return pd.read_sql_query(requete, connexion, params=params)


def main() -> None:
    st.set_page_config(page_title="Eau potable 35", layout="wide")
    st.title("Qualité de l'eau potable")
    st.caption("Ille-et-Vilaine · 1er janvier au 30 juin 2026 · données nettoyées")

    if not BASE.is_file():
        st.error(f"Base introuvable : {BASE}. Lance d'abord le DAG pour la produire.")
        return

    volume = lire(
        """
        SELECT
            (SELECT COUNT(*) FROM fact_analyses_eau) AS analyses,
            (SELECT COUNT(*) FROM prelevements) AS prelevements,
            (SELECT COUNT(DISTINCT code_commune) FROM prelevements) AS communes,
            (SELECT COUNT(*) FROM rejets) AS rejets
        """
    ).iloc[0]

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Analyses", f"{int(volume.analyses):,}".replace(",", " "))
    c2.metric("Prélèvements", f"{int(volume.prelevements):,}".replace(",", " "))
    c3.metric("Communes", int(volume.communes))
    c4.metric("Lignes rejetées", int(volume.rejets))

    vue, communes, parametres, detail = st.tabs(
        ["Vue d'ensemble", "Communes", "Paramètres", "Détail d'une analyse"]
    )

    with vue:
        afficher_vue()
    with communes:
        afficher_communes()
    with parametres:
        afficher_parametres()
    with detail:
        afficher_detail()


def afficher_vue() -> None:
    statuts = lire(
        """
        SELECT statut_resultat, COUNT(*) AS nb
        FROM fact_analyses_eau
        GROUP BY statut_resultat
        """
    )
    statuts["statut"] = statuts["statut_resultat"].map(STATUTS)
    mois = lire(
        """
        SELECT mois, COUNT(*) AS prelevements
        FROM prelevements
        GROUP BY mois
        ORDER BY mois
        """
    )

    gauche, droite = st.columns(2)
    with gauche:
        st.subheader("Comment les résultats ont été lus")
        st.altair_chart(
            alt.Chart(statuts)
            .mark_bar()
            .encode(
                x=alt.X("statut:N", sort="-y", title=None),
                y=alt.Y("nb:Q", title="Analyses"),
                tooltip=["statut", "nb"],
            )
            .properties(height=320),
            width="stretch",
        )
        st.info(
            "Un résultat « < seuil » n'est pas un zéro. "
            "La valeur numérique reste vide, et le seuil est stocké à part."
        )
    with droite:
        st.subheader("Prélèvements par mois")
        st.altair_chart(
            alt.Chart(mois)
            .mark_bar()
            .encode(
                x=alt.X("mois:N", title=None),
                y=alt.Y("prelevements:Q", title="Prélèvements"),
                tooltip=["mois", "prelevements"],
            )
            .properties(height=320),
            width="stretch",
        )


def afficher_communes() -> None:
    st.subheader("Conformité par commune")
    st.caption("Comptée au niveau du prélèvement, sur toute la période.")
    tableau = lire(
        """
        SELECT nom_commune, nb_prelevements, nb_analyses,
               nb_prelevements_nc_limites,
               taux_conformite_limites_pc_pct,
               taux_conformite_limites_bact_pct
        FROM agg_qualite_commune
        WHERE type_periode = 'total'
        ORDER BY nb_prelevements_nc_limites DESC, nom_commune
        """
    )
    st.dataframe(
        tableau,
        width="stretch",
        hide_index=True,
        column_config={
            "nom_commune": "Commune",
            "nb_prelevements": "Prélèvements",
            "nb_analyses": "Analyses",
            "nb_prelevements_nc_limites": "Non conformes (limites)",
            "taux_conformite_limites_pc_pct": "Conformité physico-chimie %",
            "taux_conformite_limites_bact_pct": "Conformité bactério %",
        },
    )

    st.subheader("Prélèvements non conformes aux limites")
    non_conformes = lire(
        """
        SELECT nom_commune, date_prelevement, code_prelevement,
               conformite_limites_bact_prelevement AS bacterio,
               conformite_limites_pc_prelevement AS physico_chimie,
               nom_distributeur
        FROM prelevements
        WHERE conformite_limites_bact_prelevement = 'N'
           OR conformite_limites_pc_prelevement = 'N'
        ORDER BY date_prelevement
        """
    )
    st.dataframe(non_conformes, width="stretch", hide_index=True)


def afficher_parametres() -> None:
    st.subheader("Paramètres sur les 6 mois")
    st.caption("Le minimum et le maximum ne portent que sur les résultats vraiment quantifiés.")
    recherche = st.text_input("Filtrer par nom", placeholder="ex. nitrates, plomb, escherichia")
    requete = """
        SELECT libelle_parametre, nb_analyses, nb_prelevements, nb_communes,
               nb_quantifies, nb_inferieurs_seuil, taux_quantification_pct,
               unite, valeur_min_quantifiee, valeur_max_quantifiee
        FROM agg_parametres
        WHERE type_periode = 'total'
    """
    params: tuple = ()
    if recherche.strip():
        requete += " AND libelle_parametre LIKE ?"
        params = (f"%{recherche.strip()}%",)
    requete += " ORDER BY nb_analyses DESC"
    st.dataframe(
        lire(requete, params),
        width="stretch",
        hide_index=True,
        column_config={
            "libelle_parametre": "Paramètre",
            "nb_analyses": "Analyses",
            "nb_prelevements": "Prélèvements",
            "nb_communes": "Communes",
            "nb_quantifies": "Quantifiés",
            "nb_inferieurs_seuil": "< seuil",
            "taux_quantification_pct": "Taux de quantification %",
            "unite": "Unité",
            "valeur_min_quantifiee": "Min quantifié",
            "valeur_max_quantifiee": "Max quantifié",
        },
    )


def afficher_detail() -> None:
    st.subheader("Lignes nettoyées")
    communes = lire(
        "SELECT DISTINCT nom_commune FROM prelevements ORDER BY nom_commune"
    )["nom_commune"]
    parametres = lire(
        """
        SELECT DISTINCT libelle_parametre
        FROM fact_analyses_eau
        ORDER BY libelle_parametre
        """
    )["libelle_parametre"]

    f1, f2, f3 = st.columns(3)
    commune = f1.selectbox("Commune", ["Toutes", *communes])
    parametre = f2.selectbox("Paramètre", ["Tous", *parametres])
    statut = f3.selectbox("Statut", ["Tous", *STATUTS.values()])

    conditions = []
    params: list = []
    if commune != "Toutes":
        conditions.append("p.nom_commune = ?")
        params.append(commune)
    if parametre != "Tous":
        conditions.append("a.libelle_parametre = ?")
        params.append(parametre)
    if statut != "Tous":
        code = next(cle for cle, libelle in STATUTS.items() if libelle == statut)
        conditions.append("a.statut_resultat = ?")
        params.append(code)
    where = ("WHERE " + " AND ".join(conditions)) if conditions else ""

    lignes = lire(
        f"""
        SELECT p.nom_commune, p.date_prelevement, a.libelle_parametre,
               a.resultat_alphanumerique, a.statut_resultat,
               a.valeur_numerique, a.seuil, a.libelle_unite
        FROM fact_analyses_eau a
        JOIN prelevements p USING (code_prelevement)
        {where}
        ORDER BY p.date_prelevement, a.libelle_parametre
        LIMIT 500
        """,
        tuple(params),
    )
    lignes["statut_resultat"] = lignes["statut_resultat"].map(STATUTS)
    st.caption(f"{len(lignes)} ligne(s) affichée(s), 500 maximum.")
    st.dataframe(
        lignes,
        width="stretch",
        hide_index=True,
        column_config={
            "nom_commune": "Commune",
            "date_prelevement": "Date",
            "libelle_parametre": "Paramètre",
            "resultat_alphanumerique": "Résultat brut",
            "statut_resultat": "Statut",
            "valeur_numerique": "Valeur numérique",
            "seuil": "Seuil",
            "libelle_unite": "Unité",
        },
    )


main()
