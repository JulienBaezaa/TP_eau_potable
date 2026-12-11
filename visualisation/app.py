"""Consultation des données nettoyées.

Lancer depuis la racine du dépôt :

    .venv/bin/streamlit run visualisation/app.py

Deux sources possibles, toujours en lecture seule :
- par défaut, la base SQLite du pipeline, data/eau_potable.db ;
- si la variable DATABASE_URL est définie, la copie PostgreSQL publiée par
  visualisation/publier_postgres.py (déploiement sur Render, voir render.yaml).
"""

import json
import os
import re
import sqlite3
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st

RACINE = Path(__file__).resolve().parents[1]
BASE = RACINE / "data" / "eau_potable.db"
# Contours des communes, produits par visualisation/recuperer_carte.py
CARTE = (
    Path(__file__).resolve().parent
    / "carte"
    / f"communes_{os.environ.get('EAU_CODE_DEPARTEMENT', '35')}.geojson"
)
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

# Carte : catégories et couleurs (gris = rien à montrer, rouge = problème)
GRIS = "#dee2e6"
ROUGE = "#e76f51"
COULEURS_CONFORMITE = {
    "Conforme": BLEU,
    "Écart aux références": "#f4a261",
    "Non conforme aux limites": ROUGE,
    "Pas de prélèvement": GRIS,
}
COULEURS_PARAMETRE = {
    "Hors limite ou référence": ROUGE,
    "Jamais quantifié (< seuil)": "#efe6d2",  # sable : à distinguer du dégradé bleu
    "Pas d'analyse": GRIS,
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


@st.cache_data(show_spinner=False)
def contours() -> list[dict]:
    """Features GeoJSON des communes du département (liste vide si le fichier manque)."""
    if not CARTE.is_file():
        return []
    return json.loads(CARTE.read_text(encoding="utf-8"))["features"]


def nombre(valeur: float) -> str:
    """12.5 -> « 12,5 » ; 3 décimales au plus, sans zéros inutiles."""
    return f"{valeur:.3f}".rstrip("0").rstrip(".").replace(".", ",")


def bornes(texte: str | None) -> tuple[float | None, float | None, str]:
    """« >=6,5 et <=9 unité pH » -> (6.5, 9.0, "unité pH"). Format publié par Hub'Eau."""
    if not texte:
        return None, None, ""
    bas = haut = None
    trouves = list(re.finditer(r"(>=|<=)\s*(\d+(?:[.,]\d+)?)", texte))
    for trouve in trouves:
        nombre_lu = float(trouve.group(2).replace(",", "."))
        if trouve.group(1) == ">=":
            bas = nombre_lu
        else:
            haut = nombre_lu
    # L'unité suit le dernier nombre ; elle peut contenir des chiffres (« n/(100mL) »)
    unite = texte[trouves[-1].end():].strip() if trouves else ""
    return bas, haut, unite


def meme_unite(a: str | None, b: str | None) -> bool:
    """Comparer un résultat à un seuil n'a de sens que dans la même unité."""
    return bool(a and b) and a.replace(" ", "").lower() == b.replace(" ", "").lower()


def carte(features: list[dict], couleurs: dict[str, str], infobulles: list) -> alt.Chart:
    """Couche de communes colorées par la propriété « categorie »."""
    return (
        alt.Chart(alt.Data(values=features))
        .mark_geoshape(stroke="white", strokeWidth=0.4)
        .encode(
            color=alt.Color(
                "properties.categorie:N",
                scale=alt.Scale(domain=list(couleurs), range=list(couleurs.values())),
                legend=alt.Legend(title=None, orient="bottom", columns=2, labelLimit=260),
            ),
            tooltip=infobulles,
        )
    )


def afficher_carte() -> None:
    features = contours()
    if not features:
        st.info(f"Carte indisponible : lance visualisation/recuperer_carte.py ({CARTE.name}).")
        return

    st.subheader("Carte des communes")
    choix, reglages = st.columns([1, 2])
    mode = choix.segmented_control(
        "Indicateur", ["Conformité", "Un paramètre"], default="Conformité"
    )
    if mode == "Un paramètre":
        graphique, legende = carte_parametre(features, reglages)
    else:
        graphique, legende = carte_conformite(features)

    st.altair_chart(
        graphique.project(type="mercator").properties(height=560).configure_view(stroke=None),
        width="stretch",
    )
    st.caption(legende)


def carte_conformite(features: list[dict]) -> tuple[alt.Chart, str]:
    conformite = lire(
        """
        SELECT code_commune, nb_prelevements, nb_prelevements_nc_limites,
               nb_nc_references_bact + nb_nc_references_pc AS nb_ecarts_references
        FROM agg_qualite_commune
        WHERE type_periode = 'total'
        """
    ).set_index("code_commune")

    enrichies = []
    for feature in features:
        code = feature["properties"]["code"]
        proprietes = {**feature["properties"], "prelevements": 0, "nc": 0, "ecarts": 0}
        if code not in conformite.index:
            proprietes["categorie"] = "Pas de prélèvement"
        else:
            ligne = conformite.loc[code]
            proprietes |= {
                "prelevements": int(ligne.nb_prelevements),
                "nc": int(ligne.nb_prelevements_nc_limites),
                "ecarts": int(ligne.nb_ecarts_references),
            }
            if proprietes["nc"]:
                proprietes["categorie"] = "Non conforme aux limites"
            elif proprietes["ecarts"]:
                proprietes["categorie"] = "Écart aux références"
            else:
                proprietes["categorie"] = "Conforme"
        enrichies.append({**feature, "properties": proprietes})

    graphique = carte(
        enrichies,
        COULEURS_CONFORMITE,
        [
            alt.Tooltip("properties.nom:N", title="Commune"),
            alt.Tooltip("properties.categorie:N", title="Statut"),
            alt.Tooltip("properties.prelevements:Q", title="Prélèvements"),
            alt.Tooltip("properties.nc:Q", title="Non conformes (limites)"),
            alt.Tooltip("properties.ecarts:Q", title="Écarts aux références"),
        ],
    )
    hors_carte = sorted(set(conformite.index) - {f["properties"]["code"] for f in features})
    legende = (
        "Limites de qualité : seuils sanitaires réglementaires. Références de qualité : "
        "indicateurs de fonctionnement des installations, sans risque sanitaire direct."
    )
    if hors_carte:
        legende += (
            f" {len(hors_carte)} commune(s) hors département desservie(s) par un réseau "
            f"du département, non dessinée(s) : {', '.join(hors_carte)}."
        )
    return graphique, legende


def carte_parametre(features: list[dict], zone) -> tuple[alt.Chart, str]:
    parametres = lire(
        """
        SELECT a.code_parametre, d.libelle_parametre, a.nb_quantifies,
               d.limite_qualite_parametre, d.reference_qualite_parametre
        FROM agg_parametres a
        JOIN dim_parametre d ON d.code_parametre = a.code_parametre
        WHERE a.type_periode = 'total' AND a.nb_quantifies > 0
          AND d.code_type_parametre = 'N'
        ORDER BY a.nb_quantifies DESC
        """
    ).set_index("code_parametre")
    codes = list(parametres.index)
    choix, statistique = zone.columns([2, 1])
    code = choix.selectbox(
        "Paramètre",
        codes,
        index=codes.index("1340") if "1340" in codes else 0,  # 1340 = nitrates (Sandre)
        format_func=lambda c: parametres.loc[c, "libelle_parametre"],
    )
    stat = statistique.selectbox("Valeur affichée", ["Maximum", "Moyenne"])

    mesures = lire(
        """
        SELECT code_commune,
               COUNT(*) AS nb_analyses,
               SUM(CASE WHEN statut_resultat = 'quantifie' THEN 1 ELSE 0 END) AS nb_quantifies,
               MIN(CASE WHEN statut_resultat = 'quantifie' THEN valeur_numerique END) AS minimum,
               MAX(CASE WHEN statut_resultat = 'quantifie' THEN valeur_numerique END) AS maximum,
               AVG(CASE WHEN statut_resultat = 'quantifie' THEN valeur_numerique END) AS moyenne,
               MAX(libelle_unite) AS unite
        FROM v_mesures
        WHERE code_parametre = ?
        GROUP BY code_commune
        """,
        (code,),
    ).set_index("code_commune")

    # Seuil de comparaison : la limite réglementaire si elle existe, sinon la référence
    parametre = parametres.loc[code]
    # pandas lit les NULL en NaN, qui est « vrai » en Python : tester avec notna
    if pd.notna(parametre.limite_qualite_parametre):
        nature, texte = "limite de qualité", parametre.limite_qualite_parametre
    elif pd.notna(parametre.reference_qualite_parametre):
        nature, texte = "référence de qualité", parametre.reference_qualite_parametre
    else:
        nature, texte = "", None
    bas, haut, unite_seuil = bornes(texte)
    unite = mesures["unite"].dropna().iloc[0] if mesures["unite"].notna().any() else ""
    comparable = (bas is not None or haut is not None) and meme_unite(unite, unite_seuil)

    categories, valeurs = [], []
    for feature in features:
        code_commune = feature["properties"]["code"]
        proprietes = {**feature["properties"], "analyses": 0, "texte": "—"}
        if code_commune not in mesures.index:
            proprietes["categorie"] = "Pas d'analyse"
            categories.append({**feature, "properties": proprietes})
            continue
        ligne = mesures.loc[code_commune]
        proprietes["analyses"] = int(ligne.nb_analyses)
        if not ligne.nb_quantifies:
            proprietes["categorie"] = "Jamais quantifié (< seuil)"
            categories.append({**feature, "properties": proprietes})
            continue
        valeur = float(ligne.maximum if stat == "Maximum" else ligne.moyenne)
        proprietes |= {"valeur": valeur, "texte": f"{nombre(valeur)} {unite}".strip()}
        depasse = comparable and (
            (haut is not None and ligne.maximum > haut) or (bas is not None and ligne.minimum < bas)
        )
        if depasse:
            proprietes["categorie"] = "Hors limite ou référence"
            categories.append({**feature, "properties": proprietes})
        else:
            valeurs.append({**feature, "properties": proprietes})

    infobulles = [
        alt.Tooltip("properties.nom:N", title="Commune"),
        alt.Tooltip("properties.texte:N", title=stat),
        alt.Tooltip("properties.analyses:Q", title="Analyses"),
    ]
    couches = []
    if categories:
        couches.append(carte(categories, COULEURS_PARAMETRE, infobulles))
    if valeurs:
        couches.append(
            alt.Chart(alt.Data(values=valeurs))
            .mark_geoshape(stroke="white", strokeWidth=0.4)
            .encode(
                color=alt.Color(
                    "properties.valeur:Q",
                    scale=alt.Scale(scheme="blues", zero=False),
                    legend=alt.Legend(
                        title=f"{stat} ({unite})" if unite else stat,
                        orient="bottom",
                        gradientLength=260,
                    ),
                ),
                tooltip=infobulles,
            )
        )
    graphique = alt.layer(*couches).resolve_scale(color="independent")

    if comparable:
        legende = (
            f"En rouge : au moins un résultat quantifié hors de la {nature} ({texte}). "
            "Moyenne et maximum ne portent que sur les résultats quantifiés."
        )
    elif texte:
        legende = (
            f"{nature.capitalize()} publiée : {texte}, dans une unité différente des résultats "
            f"({unite}) : pas de comparaison automatique."
        )
    else:
        legende = "Pas de limite ni de référence de qualité publiée pour ce paramètre."
    return graphique, legende


def afficher_communes() -> None:
    afficher_carte()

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
