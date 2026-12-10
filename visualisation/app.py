"""Consultation des données nettoyées.

Lancer depuis la racine du dépôt :

    .venv/bin/streamlit run visualisation/app.py

Deux sources possibles, toujours en lecture seule :
- par défaut, la base SQLite du pipeline, data/eau_potable.db ;
- si la variable DATABASE_URL est définie, la copie PostgreSQL publiée par
  visualisation/publier_postgres.py (déploiement sur Render, voir render.yaml).
"""

import os
import sqlite3
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st

RACINE = Path(__file__).resolve().parents[1]
BASE = RACINE / "data" / "eau_potable.db"
URL_POSTGRES = os.environ.get("DATABASE_URL", "")
POSTGRES = bool(URL_POSTGRES)
# Recherche insensible à la casse : LIKE l'est déjà en SQLite, pas en PostgreSQL
LIKE = "ILIKE" if POSTGRES else "LIKE"

STATUTS = {
    "inferieur_seuil": "< seuil",
    "quantifie": "Quantifié",
    "qualitatif": "Qualitatif",
    "non_mesure": "Non mesuré",
    "superieur_seuil": "> seuil",
}

# Palette alignée sur le thème de .streamlit/config.toml
BLEU = "#0077b6"
BLEU_CLAIR = "#00b4d8"
COULEURS_STATUTS = {
    "< seuil": "#90e0ef",
    "Quantifié": BLEU,
    "Qualitatif": BLEU_CLAIR,
    "Non mesuré": "#adb5bd",
    "> seuil": "#e76f51",
}


def pourcentage(libelle: str) -> st.column_config.ProgressColumn:
    """Colonne de taux (0 à 100 %) affichée en barre de progression."""
    return st.column_config.ProgressColumn(libelle, min_value=0, max_value=100, format="%.1f %%")


@st.cache_resource(show_spinner=False)
def moteur_postgres():
    """Pool de connexions PostgreSQL, en lecture seule, partagé par les sessions."""
    from sqlalchemy import create_engine  # importé seulement en mode PostgreSQL

    # Render fournit postgres:// ou postgresql:// ; SQLAlchemy veut le pilote explicite
    url = URL_POSTGRES.replace("postgres://", "postgresql://", 1)
    url = url.replace("postgresql://", "postgresql+psycopg://", 1)
    return create_engine(
        url,
        pool_pre_ping=True,
        connect_args={"options": "-c default_transaction_read_only=on"},
    )


@st.cache_data(show_spinner=False, ttl=600)
def lire(requete: str, params: tuple = ()) -> pd.DataFrame:
    """Les requêtes sont écrites avec des paramètres « ? » (style SQLite)."""
    if POSTGRES:
        return pd.read_sql_query(requete.replace("?", "%s"), moteur_postgres(), params=params)
    connexion = sqlite3.connect(f"{BASE.as_uri()}?mode=ro", uri=True)
    try:
        return pd.read_sql_query(requete, connexion, params=params)
    finally:
        connexion.close()


def main() -> None:
    st.set_page_config(page_title="Eau potable 35", page_icon="💧", layout="wide")
    st.title("💧 Qualité de l'eau potable")
    st.caption("Ille-et-Vilaine · 1er janvier au 30 juin 2026 · données nettoyées")

    if not POSTGRES and not BASE.is_file():
        st.error(f"Base introuvable : {BASE}. Lance d'abord le DAG pour la produire.")
        return

    try:
        volume = lire(
            """
            SELECT
                (SELECT COUNT(*) FROM v_mesures) AS analyses,
                (SELECT COUNT(*) FROM v_prelevements) AS prelevements,
                (SELECT COUNT(DISTINCT code_commune) FROM v_prelevements) AS communes,
                (SELECT COUNT(*) FROM rejets) AS rejets
            """
        ).iloc[0]
    except Exception as erreur:  # base PostgreSQL injoignable ou pas encore publiée
        st.error(f"Lecture de la base impossible ({type(erreur).__name__}).")
        st.caption("En mode PostgreSQL, lance d'abord visualisation/publier_postgres.py.")
        return

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("🧪 Analyses", f"{int(volume.analyses):,}".replace(",", " "), border=True)
    c2.metric("🚰 Prélèvements", f"{int(volume.prelevements):,}".replace(",", " "), border=True)
    c3.metric("📍 Communes", int(volume.communes), border=True)
    c4.metric("🗑️ Lignes rejetées", int(volume.rejets), border=True)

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
        FROM v_mesures
        GROUP BY statut_resultat
        """
    )
    statuts["statut"] = statuts["statut_resultat"].map(STATUTS)
    mois = lire(
        """
        SELECT mois, COUNT(*) AS prelevements
        FROM v_prelevements
        GROUP BY mois
        ORDER BY mois
        """
    )

    gauche, droite = st.columns(2)
    with gauche:
        st.subheader("Comment les résultats ont été lus")
        st.altair_chart(
            alt.Chart(statuts)
            .mark_bar(cornerRadiusTopLeft=4, cornerRadiusTopRight=4)
            .encode(
                x=alt.X("statut:N", sort="-y", title=None, axis=alt.Axis(labelAngle=0)),
                y=alt.Y("nb:Q", title="Analyses"),
                color=alt.Color(
                    "statut:N",
                    scale=alt.Scale(
                        domain=list(COULEURS_STATUTS), range=list(COULEURS_STATUTS.values())
                    ),
                    legend=None,
                ),
                tooltip=[
                    alt.Tooltip("statut", title="Statut"),
                    alt.Tooltip("nb", title="Analyses"),
                ],
            )
            .properties(height=320),
            width="stretch",
        )
        st.info(
            icon="ℹ️",
            body="Un résultat « < seuil » n'est pas un zéro. "
            "La valeur numérique reste vide, et le seuil est stocké à part."
        )
    with droite:
        st.subheader("Prélèvements par mois")
        st.altair_chart(
            alt.Chart(mois)
            .mark_bar(color=BLEU, cornerRadiusTopLeft=4, cornerRadiusTopRight=4)
            .encode(
                x=alt.X("mois:N", title=None, axis=alt.Axis(labelAngle=0)),
                y=alt.Y("prelevements:Q", title="Prélèvements"),
                tooltip=[
                    alt.Tooltip("mois", title="Mois"),
                    alt.Tooltip("prelevements", title="Prélèvements"),
                ],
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
            "taux_conformite_limites_pc_pct": pourcentage("Conformité physico-chimie"),
            "taux_conformite_limites_bact_pct": pourcentage("Conformité bactério"),
        },
    )

    st.subheader("Prélèvements non conformes aux limites")
    non_conformes = lire(
        """
        SELECT nom_commune, date_prelevement, code_prelevement,
               conformite_limites_bact_prelevement AS bacterio,
               conformite_limites_pc_prelevement AS physico_chimie,
               nom_distributeur
        FROM v_prelevements
        WHERE conformite_limites_bact_prelevement = 'N'
           OR conformite_limites_pc_prelevement = 'N'
        ORDER BY date_prelevement
        """
    )
    if non_conformes.empty:
        st.success("Aucun prélèvement non conforme aux limites sur la période.", icon="✅")
    else:
        st.warning(f"{len(non_conformes)} prélèvement(s) non conforme(s) aux limites.", icon="⚠️")
        st.dataframe(
            non_conformes,
            width="stretch",
            hide_index=True,
            column_config={
                "nom_commune": "Commune",
                "date_prelevement": "Date",
                "code_prelevement": "Prélèvement",
                "bacterio": "Bactério",
                "physico_chimie": "Physico-chimie",
                "nom_distributeur": "Distributeur",
            },
        )


def afficher_parametres() -> None:
    st.subheader("Paramètres sur les 6 mois")
    st.caption("Le minimum et le maximum ne portent que sur les résultats vraiment quantifiés.")
    recherche = st.text_input(
        "Filtrer par nom", placeholder="ex. nitrates, plomb, escherichia", icon="🔎"
    )
    requete = """
        SELECT libelle_parametre, nb_analyses, nb_prelevements, nb_communes,
               nb_quantifies, nb_inferieurs_seuil, taux_quantification_pct,
               unite, valeur_min_quantifiee, valeur_max_quantifiee
        FROM agg_parametres
        WHERE type_periode = 'total'
    """
    params: tuple = ()
    if recherche.strip():
        requete += f" AND libelle_parametre {LIKE} ?"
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
            "taux_quantification_pct": pourcentage("Taux de quantification"),
            "unite": "Unité",
            "valeur_min_quantifiee": "Min quantifié",
            "valeur_max_quantifiee": "Max quantifié",
        },
    )


def afficher_detail() -> None:
    st.subheader("Lignes nettoyées")
    communes = lire(
        "SELECT DISTINCT nom_commune FROM v_prelevements ORDER BY nom_commune"
    )["nom_commune"]
    parametres = lire(
        """
        SELECT DISTINCT libelle_parametre
        FROM v_mesures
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
        FROM v_mesures a
        JOIN v_prelevements p USING (code_prelevement)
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
