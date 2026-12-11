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
# Codes de conformité Hub'Eau d'un prélèvement
CONFORMITES = {
    "C": "Conforme",
    "D": "Dérogation",
    "N": "Non conforme",
    "S": "Sans objet",
    "NR": "Non renseigné",
}
MOIS = ["janvier", "février", "mars", "avril", "mai", "juin", "juillet", "août",
        "septembre", "octobre", "novembre", "décembre"]
MOIS_COURTS = ["janv.", "févr.", "mars", "avr.", "mai", "juin", "juil.", "août",
               "sept.", "oct.", "nov.", "déc."]
SOURCE_API = "https://hubeau.eaufrance.fr/page/api-qualite-eau-potable"

# Palette alignée sur le thème de .streamlit/config.toml
BLEU = "#0077b6"
BLEU_CLAIR = "#00b4d8"
TEXTE = "#1b2a36"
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
ORANGE = "#f4a261"
COULEURS_CONFORMITE = {
    "Conforme": BLEU,
    "Écart aux références": ORANGE,
    "Non conforme aux limites": ROUGE,
    "Pas de prélèvement": GRIS,
}
COULEURS_PARAMETRE = {
    "Hors limite ou référence": ROUGE,
    "Jamais quantifié (< seuil)": "#efe6d2",  # sable : à distinguer du dégradé bleu
    "Pas d'analyse": GRIS,
}

# Axes Vega-Lite au format français : 45 000 et non 45,000
AXE_ENTIERS = alt.Axis(
    labelExpr="replace(format(datum.value, ',d'), regexp(',', 'g'), ' ')",
    grid=True,
    gridColor="#e6eef3",
    domain=False,
    ticks=False,
)

# Une seule règle CSS : réduire la marge au-dessus du titre
STYLE = """
<style>
[data-testid="stMainBlockContainer"] { padding-top: 2.5rem; }
</style>
"""


def entier(valeur: float) -> str:
    """12345 -> « 12 345 » (espace insécable)."""
    return f"{int(valeur):,}".replace(",", " ")


def nombre(valeur: float) -> str:
    """12.5 -> « 12,5 » ; 3 décimales au plus, sans zéros inutiles."""
    return f"{valeur:.3f}".rstrip("0").rstrip(".").replace(".", ",")


def nombre_ou_tiret(valeur) -> str:
    """Comme nombre(), mais « — » pour une valeur absente (au lieu de « None »)."""
    return nombre(float(valeur)) if pd.notna(valeur) else "—"


def sans_unite(unites: pd.Series) -> pd.Series:
    """« SANS OBJET » (paramètre qualitatif) ou vide -> « — »."""
    return unites.where(unites.notna() & (unites.str.upper() != "SANS OBJET"), "—")


def pourcent(part: float) -> str:
    """94.62 -> « 94,6 % » ; les parts infimes restent visibles : « < 0,1 % »."""
    if 0 < part < 0.1:
        return "< 0,1 %"
    return f"{part:.1f}".replace(".", ",") + " %"


def date_longue(texte: str) -> str:
    """« 2026-01-01 » -> « 1er janvier 2026 »."""
    jour = pd.Timestamp(texte[:10])
    numero = "1er" if jour.day == 1 else str(jour.day)
    return f"{numero} {MOIS[jour.month - 1]} {jour.year}"


def libelles_mois(mois: pd.Series) -> pd.Series:
    """« 2026-01 » -> « janv. » ; l'année est ajoutée si la fenêtre en couvre deux."""
    annees = mois.str[:4]
    avec_annee = annees.nunique() > 1
    return mois.map(
        lambda m: MOIS_COURTS[int(m[5:7]) - 1] + (f" {m[2:4]}" if avec_annee else "")
    )


def pourcentage(libelle: str) -> st.column_config.ProgressColumn:
    """Colonne de taux (0 à 100 %) affichée en barre de progression."""
    return st.column_config.ProgressColumn(libelle, min_value=0, max_value=100, format="%.1f %%")


def texte_a_droite(libelle: str) -> st.column_config.TextColumn:
    """Nombre déjà formaté en texte, aligné comme un nombre."""
    return st.column_config.TextColumn(libelle, alignment="right")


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


def perimetre() -> dict:
    """Département, fenêtre et date de publication, lus dans la base (pas codés en dur)."""
    donnees = lire(
        """
        SELECT MAX(nom_departement) AS departement, MAX(code_departement) AS code,
               MIN(date_jour) AS debut, MAX(date_jour) AS fin
        FROM v_prelevements
        """
    ).iloc[0]
    infos = {
        "departement": donnees.departement or "",
        "code": donnees.code or "",
        "debut": donnees.debut,
        "fin": donnees.fin,
        "publication": None,
    }
    # La fenêtre demandée à l'API (run_audit) prime sur les dates réellement observées
    audit = lire(
        """
        SELECT date_min, date_max, fin_utc
        FROM run_audit
        WHERE statut = 'succes'
        ORDER BY fin_utc DESC
        LIMIT 1
        """
    )
    if not audit.empty:
        ligne = audit.iloc[0]
        infos |= {"debut": ligne.date_min, "fin": ligne.date_max, "publication": ligne.fin_utc}
    return infos


def main() -> None:
    st.set_page_config(page_title="Qualité de l'eau potable", page_icon="💧", layout="wide")
    st.html(STYLE)

    if not POSTGRES and not BASE.is_file():
        st.title("Qualité de l'eau potable", anchor=False)
        st.error(f"Base introuvable : {BASE}. Lance d'abord le DAG pour la produire.")
        return

    try:
        volume = lire(
            """
            SELECT
                (SELECT COUNT(*) FROM v_mesures) AS analyses,
                (SELECT COUNT(*) FROM v_prelevements) AS prelevements,
                (SELECT COUNT(DISTINCT code_commune) FROM v_prelevements) AS communes,
                (SELECT COUNT(*) FROM rejets) AS rejets,
                (SELECT SUM(CASE WHEN conformite_limites_bact_prelevement IN ('C', 'D', 'N')
                                   OR conformite_limites_pc_prelevement IN ('C', 'D', 'N')
                            THEN 1 ELSE 0 END) FROM v_prelevements) AS evalues,
                (SELECT SUM(CASE WHEN conformite_limites_bact_prelevement = 'N'
                                   OR conformite_limites_pc_prelevement = 'N'
                            THEN 1 ELSE 0 END) FROM v_prelevements) AS non_conformes
            """
        ).iloc[0]
        infos = perimetre()
    except Exception as erreur:  # base PostgreSQL injoignable ou pas encore publiée
        st.title("Qualité de l'eau potable", anchor=False)
        st.error(f"Lecture de la base impossible ({type(erreur).__name__}).")
        st.caption("En mode PostgreSQL, lance d'abord visualisation/publier_postgres.py.")
        return

    afficher_entete(volume, infos)

    vue, communes, parametres, detail = st.tabs(
        [
            ":material/insights: Vue d'ensemble",
            ":material/map: Communes",
            ":material/science: Paramètres",
            ":material/table_rows: Détail des analyses",
        ]
    )
    with vue:
        afficher_vue()
    with communes:
        afficher_communes()
    with parametres:
        afficher_parametres()
    with detail:
        afficher_detail()

    pied = f"Source : [Hub'Eau, qualité de l'eau potable]({SOURCE_API})"
    if infos["publication"]:
        pied += f" · données chargées le {date_longue(infos['publication'])}"
    st.divider()
    st.caption(pied)


def afficher_entete(volume: pd.Series, infos: dict) -> None:
    st.title("💧 Qualité de l'eau potable", anchor=False)
    territoire = infos["departement"] or "Département"
    if infos["code"]:
        territoire += f" ({infos['code']})"
    rejets = int(volume.rejets)
    st.caption(
        f"{territoire} · du {date_longue(infos['debut'])} au {date_longue(infos['fin'])} · "
        f"données nettoyées, {entier(rejets)} ligne{'s' if rejets > 1 else ''} "
        f"rejetée{'s' if rejets > 1 else ''} au contrôle"
    )

    evalues = int(volume.evalues or 0)
    non_conformes = int(volume.non_conformes or 0)

    c1, c2, c3, c4 = st.columns(4)
    if evalues:
        taux = 100 * (evalues - non_conformes) / evalues
        c1.metric(
            "Conformité aux limites",
            pourcent(taux),
            delta=(
                f"{non_conformes} prélèvement{'s' if non_conformes > 1 else ''} "
                f"non conforme{'s' if non_conformes > 1 else ''}"
                if non_conformes
                else "aucun prélèvement non conforme"
            ),
            delta_color="inverse" if non_conformes else "normal",
            delta_arrow="off",
            icon=":material/verified:",
            help="Part des prélèvements évalués qui respectent les limites de qualité "
            "(seuils sanitaires), en bactériologie comme en physico-chimie.",
            border=True,
        )
    else:
        c1.metric("Conformité aux limites", "—", icon=":material/verified:", border=True)
    c2.metric(
        "Prélèvements",
        entier(volume.prelevements),
        icon=":material/water_drop:",
        help="Un prélèvement = un passage au robinet ou en station.",
        border=True,
    )
    c3.metric(
        "Analyses",
        entier(volume.analyses),
        icon=":material/science:",
        help="Une analyse = un paramètre mesuré sur un prélèvement.",
        border=True,
    )
    c4.metric("Communes", entier(volume.communes), icon=":material/location_on:", border=True)


def afficher_vue() -> None:
    statuts = lire(
        """
        SELECT statut_resultat, COUNT(*) AS nb
        FROM v_mesures
        GROUP BY statut_resultat
        """
    )
    statuts["statut"] = statuts["statut_resultat"].map(STATUTS)
    total = statuts["nb"].sum()
    statuts["etiquette"] = [
        f"{entier(nb)}  ({pourcent(100 * nb / total)})" for nb in statuts["nb"]
    ]

    mois = lire(
        """
        SELECT mois,
               CASE
                   WHEN conformite_limites_bact_prelevement = 'N'
                     OR conformite_limites_pc_prelevement = 'N'
                   THEN 'Non conforme aux limites'
                   WHEN conformite_references_bact_prelevement = 'N'
                     OR conformite_references_pc_prelevement = 'N'
                   THEN 'Écart aux références'
                   ELSE 'Conforme'
               END AS categorie,
               COUNT(*) AS nb
        FROM v_prelevements
        GROUP BY 1, 2
        ORDER BY 1
        """
    )
    mois["libelle"] = libelles_mois(mois["mois"])
    ordre_categories = list(COULEURS_CONFORMITE)[:3]
    mois["ordre"] = mois["categorie"].map(ordre_categories.index)
    ordre_mois = list(dict.fromkeys(mois["libelle"]))

    gauche, droite = st.columns(2, gap="large")
    with gauche:
        st.subheader("Comment les résultats ont été lus", anchor=False)
        st.caption(
            "Un résultat « < seuil » n'est pas un zéro : la valeur numérique reste vide "
            "et le seuil de quantification est stocké à part."
        )
        base = alt.Chart(statuts).encode(
            y=alt.Y(
                "statut:N",
                sort=list(COULEURS_STATUTS),
                title=None,
                axis=alt.Axis(domain=False, ticks=False, labelFontSize=13, labelPadding=8),
            ),
            x=alt.X(
                "nb:Q",
                title=None,
                axis=None,
                # place à droite pour l'étiquette de la plus grande barre
                scale=alt.Scale(domain=[0, float(statuts["nb"].max()) * 1.35]),
            ),
            tooltip=[
                alt.Tooltip("statut:N", title="Statut"),
                alt.Tooltip("etiquette:N", title="Analyses"),
            ],
        )
        barres = base.mark_bar(cornerRadiusEnd=4, height=26).encode(
            color=alt.Color(
                "statut:N",
                scale=alt.Scale(
                    domain=list(COULEURS_STATUTS), range=list(COULEURS_STATUTS.values())
                ),
                legend=None,
            )
        )
        etiquettes = base.mark_text(align="left", dx=6, color=TEXTE, fontSize=12).encode(
            text="etiquette:N"
        )
        st.altair_chart(
            (barres + etiquettes).properties(height=300).configure_view(stroke=None),
            width="stretch",
        )

    with droite:
        st.subheader("Conformité des prélèvements par mois", anchor=False)
        st.caption(
            "Limites : seuils sanitaires. Références : indicateurs de fonctionnement des "
            "installations, sans risque sanitaire direct."
        )
        empile = (
            alt.Chart(mois)
            .mark_bar()
            .encode(
                x=alt.X(
                    "libelle:N",
                    sort=ordre_mois,
                    title=None,
                    axis=alt.Axis(labelAngle=0, labelFontSize=13, domain=False, ticks=False),
                ),
                y=alt.Y("nb:Q", title=None, axis=AXE_ENTIERS, stack="zero"),
                color=alt.Color(
                    "categorie:N",
                    scale=alt.Scale(
                        domain=ordre_categories,
                        range=[COULEURS_CONFORMITE[c] for c in ordre_categories],
                    ),
                    legend=alt.Legend(title=None, orient="top", labelFontSize=12),
                ),
                order=alt.Order("ordre:Q"),
                tooltip=[
                    alt.Tooltip("libelle:N", title="Mois"),
                    alt.Tooltip("categorie:N", title="Statut"),
                    alt.Tooltip("nb:Q", title="Prélèvements"),
                ],
            )
        )
        totaux = (
            alt.Chart(mois)
            .transform_aggregate(total="sum(nb)", groupby=["libelle"])
            .mark_text(dy=-8, color=TEXTE, fontSize=12)
            .encode(x=alt.X("libelle:N", sort=ordre_mois), y="total:Q", text="total:Q")
        )
        st.altair_chart(
            (empile + totaux).properties(height=300).configure_view(stroke=None),
            width="stretch",
        )


@st.cache_data(show_spinner=False)
def contours() -> list[dict]:
    """Features GeoJSON des communes du département (liste vide si le fichier manque)."""
    if not CARTE.is_file():
        return []
    return json.loads(CARTE.read_text(encoding="utf-8"))["features"]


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
    """Couche de communes colorées par la propriété « categorie ».

    Pas de légende Altair : le panneau à droite de la carte en tient lieu (pastilles).
    """
    return (
        alt.Chart(alt.Data(values=features))
        .mark_geoshape(stroke="white", strokeWidth=0.4)
        .encode(
            color=alt.Color(
                "properties.categorie:N",
                scale=alt.Scale(domain=list(couleurs), range=list(couleurs.values())),
                legend=None,
            ),
            tooltip=infobulles,
        )
    )


def pastilles(zone, comptes: dict[str, int], couleurs: dict[str, str]) -> None:
    """Légende de la carte : une pastille de couleur et un nombre de communes par catégorie."""
    lignes = []
    for categorie, couleur in couleurs.items():
        nb = comptes.get(categorie, 0)
        lignes.append(
            f'<div style="display:flex;align-items:center;gap:.6rem;margin:.35rem 0">'
            f'<span style="width:.9rem;height:.9rem;border-radius:3px;background:{couleur};'
            f'flex:none"></span>'
            f'<span style="min-width:2.2rem;text-align:right;font-weight:600">{nb}</span>'
            f"<span>{categorie}</span></div>"
        )
    zone.html("".join(lignes))


def afficher_carte() -> None:
    features = contours()
    if not features:
        st.info(f"Carte indisponible : lance visualisation/recuperer_carte.py ({CARTE.name}).")
        return

    st.subheader("Carte des communes", anchor=False)
    choix, reglages = st.columns([1, 2], vertical_alignment="bottom")
    mode = choix.segmented_control(
        "Indicateur", ["Conformité", "Un paramètre"], default="Conformité"
    )
    gauche, droite = st.columns([3, 2], gap="large")
    if mode == "Un paramètre":
        graphique, legende = carte_parametre(features, reglages, droite)
    else:
        graphique, legende = carte_conformite(features, droite)

    with gauche:
        st.altair_chart(
            graphique.project(type="mercator").properties(height=620).configure_view(stroke=None),
            width="stretch",
        )
        st.caption(legende)


def carte_conformite(features: list[dict], panneau) -> tuple[alt.Chart, str]:
    conformite = lire(
        """
        SELECT code_commune, nom_commune, nb_prelevements, nb_prelevements_nc_limites,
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

    with panneau:
        st.markdown("**Communes par statut**")
        comptes = pd.Series([f["properties"]["categorie"] for f in enrichies]).value_counts()
        pastilles(st, comptes.to_dict(), COULEURS_CONFORMITE)
        a_surveiller = conformite[
            (conformite.nb_prelevements_nc_limites > 0) | (conformite.nb_ecarts_references > 0)
        ].sort_values(
            ["nb_prelevements_nc_limites", "nb_ecarts_references", "nom_commune"],
            ascending=[False, False, True],
        )
        st.markdown(f"**Communes à surveiller** ({len(a_surveiller)})")
        st.dataframe(
            a_surveiller[
                ["nom_commune", "nb_prelevements_nc_limites", "nb_ecarts_references",
                 "nb_prelevements"]
            ],
            hide_index=True,
            height=360,
            column_config={
                "nom_commune": "Commune",
                "nb_prelevements_nc_limites": "Non conformes",
                "nb_ecarts_references": "Écarts réf.",
                "nb_prelevements": "Prélèvements",
            },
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


def carte_parametre(features: list[dict], zone, panneau) -> tuple[alt.Chart, str]:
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
               MAX(nom_commune) AS nom_commune,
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
                        orient="top",
                        direction="horizontal",
                        titleOrient="left",
                        gradientLength=220,
                    ),
                ),
                tooltip=infobulles,
            )
        )
    graphique = alt.layer(*couches).resolve_scale(color="independent")

    with panneau:
        if texte:
            st.markdown(f"**{nature.capitalize()}** : {texte}")
        st.markdown("**Communes hors dégradé**")
        comptes = pd.Series([f["properties"]["categorie"] for f in categories]).value_counts()
        pastilles(st, comptes.to_dict(), COULEURS_PARAMETRE)
        colonne = "maximum" if stat == "Maximum" else "moyenne"
        classement = mesures[mesures.nb_quantifies > 0].sort_values(colonne, ascending=False)
        classement = classement.assign(
            valeur=classement[colonne].map(lambda v: f"{nombre(v)} {unite}".strip())
        )
        st.markdown(f"**Valeurs les plus élevées** ({stat.lower()})")
        st.dataframe(
            classement[["nom_commune", "valeur", "nb_analyses"]],
            hide_index=True,
            height=360,
            column_config={
                "nom_commune": "Commune",
                "valeur": texte_a_droite(stat),
                "nb_analyses": "Analyses",
            },
        )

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

    st.subheader("Conformité par commune", anchor=False)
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

    st.subheader("Prélèvements non conformes aux limites", anchor=False)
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
        for colonne in ("bacterio", "physico_chimie"):
            non_conformes[colonne] = non_conformes[colonne].map(CONFORMITES).fillna("—")
        non_conformes["date_prelevement"] = dates(non_conformes["date_prelevement"])
        st.dataframe(
            non_conformes,
            width="stretch",
            hide_index=True,
            column_config={
                "nom_commune": "Commune",
                "date_prelevement": st.column_config.DatetimeColumn(
                    "Date", format="DD/MM/YYYY HH:mm"
                ),
                "code_prelevement": "Prélèvement",
                "bacterio": "Bactério",
                "physico_chimie": "Physico-chimie",
                "nom_distributeur": "Distributeur",
            },
        )


def dates(colonne: pd.Series) -> pd.Series:
    """Dates ISO (heure locale, avec ou sans décalage) -> datetime naïf pour l'affichage."""
    converties = pd.to_datetime(colonne, errors="coerce", utc=False, format="ISO8601")
    if getattr(converties.dt, "tz", None) is not None:
        converties = converties.dt.tz_localize(None)
    return converties


def afficher_parametres() -> None:
    st.subheader("Paramètres sur la période", anchor=False)
    st.caption("Le minimum et le maximum ne portent que sur les résultats vraiment quantifiés.")
    recherche = st.text_input(
        "Filtrer par nom",
        placeholder="ex. nitrates, plomb, escherichia",
        icon=":material/search:",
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
    tableau = lire(requete, params)
    for colonne in ("valeur_min_quantifiee", "valeur_max_quantifiee"):
        tableau[colonne] = tableau[colonne].map(nombre_ou_tiret)
    tableau["unite"] = sans_unite(tableau["unite"])
    st.dataframe(
        tableau,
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
            "valeur_min_quantifiee": texte_a_droite("Min quantifié"),
            "valeur_max_quantifiee": texte_a_droite("Max quantifié"),
        },
    )


def afficher_detail() -> None:
    st.subheader("Lignes nettoyées", anchor=False)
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
    lignes["date_prelevement"] = dates(lignes["date_prelevement"])
    for colonne in ("valeur_numerique", "seuil"):
        lignes[colonne] = lignes[colonne].map(nombre_ou_tiret)
    lignes["libelle_unite"] = sans_unite(lignes["libelle_unite"])
    st.caption(f"{len(lignes)} ligne(s) affichée(s), 500 maximum.")
    st.dataframe(
        lignes,
        width="stretch",
        hide_index=True,
        column_config={
            "nom_commune": "Commune",
            "date_prelevement": st.column_config.DatetimeColumn(
                "Date", format="DD/MM/YYYY HH:mm"
            ),
            "libelle_parametre": "Paramètre",
            "resultat_alphanumerique": "Résultat brut",
            "statut_resultat": "Statut",
            "valeur_numerique": texte_a_droite("Valeur numérique"),
            "seuil": texte_a_droite("Seuil"),
            "libelle_unite": "Unité",
        },
    )


main()
