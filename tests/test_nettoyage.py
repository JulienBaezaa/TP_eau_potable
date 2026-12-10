import pytest

from eau_potable.nettoyage import (
    NON_RENSEIGNE,
    completer_categories,
    controler_geographie,
    decimale_virgule,
    hors_bornes,
    interpreter_resultat,
    nettoyer_lignes,
    pourcentage,
    reparer_mots_coupes,
    valeurs_atypiques,
)


@pytest.mark.parametrize("alpha, num, type_p, attendu", [
    ("8,1", 8.1, "N", ("quantifie", 8.1, None)),
    ("0", 0.0, "N", ("quantifie", 0.0, None)),
    ("<0,020", 0.0, "N", ("inferieur_seuil", None, 0.02)),
    ("<SEUIL", 0.0, "N", ("inferieur_seuil", None, None)),
    (">300", 300.0, "N", ("superieur_seuil", 300.0, 300.0)),
    ("Aspect normal", 0.0, "O", ("qualitatif", None, None)),
    ("N.M.", None, "N", ("non_mesure", None, None)),
    (None, None, "N", ("non_mesure", None, None)),
    ("traces", 0.0, "N", ("inconnu", 0.0, None)),
])
def test_interpreter_resultat(alpha, num, type_p, attendu):
    assert interpreter_resultat(alpha, num, type_p) == attendu


def test_inferieur_seuil_n_est_pas_un_zero():
    statut_zero, valeur_zero, _ = interpreter_resultat("0", 0.0, "N")
    statut_inf, valeur_inf, _ = interpreter_resultat("<0,020", 0.0, "N")
    assert valeur_zero == 0.0 and valeur_inf is None
    assert statut_zero != statut_inf


def test_trois_grains_et_dates_locales(lignes, perimetre):
    r = nettoyer_lignes(lignes, perimetre)
    assert r["resume"]["nb_analyses"] == len(lignes)
    assert r["resume"]["nb_rejets"] == 0
    assert len(r["prelevements"]) == len({l["code_prelevement"] for l in lignes})
    p = r["prelevements"][0]
    assert p["date_prelevement"].tzinfo is None  # heure locale : le « Z » est ignoré
    assert p["mois"] == p["date_jour"].strftime("%Y-%m")
    assert len({a["cle_analyse"] for a in r["mesures"]}) == len(lignes)


def test_reseaux_dedoublonnes_par_prelevement(lignes, perimetre):
    for l in lignes:  # installation amont qui alimente 2 UDI
        l["code_prelevement"] = "P1"
        l["code_installation_amont"] = "I9"
        l["reseaux"] = [{"code": "R1", "nom": "A"}, {"code": "R2", "nom": "B", "debit": "70 %"}]
    r = nettoyer_lignes(lignes, perimetre)
    assert {(x["code_prelevement"], x["code_reseau"], x["debit_pct"])
            for x in r["prelevement_reseau"]} == {("P1", "R1", None), ("P1", "R2", 70.0)}


@pytest.mark.parametrize("texte, attendu", [
    ("70 %", 70.0), ("100%", 100.0), ("12,5 %", 12.5), (None, None), ("beaucoup", None),
])
def test_pourcentage(texte, attendu):
    assert pourcentage(texte) == attendu


def test_decimale_virgule_uniformise_les_limites():
    assert decimale_virgule("<=0.1 µg/L") == decimale_virgule("<=0,1 µg/L") == "<=0,1 µg/L"
    assert decimale_virgule(None) is None


def test_mots_coupes_recolles_sans_souder_de_vrais_mots():
    textes = [
        "Contrôle réalisé à la sui te d'un non-respect sur le prélèvem ent du 12/03 .",
        "Contrôle réalisé à la suite d'un prélèvement conforme.Cependant, de la chlore.",
        "Le prélèvement de la semaine.",
    ]
    r = reparer_mots_coupes(textes)
    assert r[textes[0]] == ("Contrôle réalisé à la suite d'un non-respect sur le "
                            "prélèvement du 12/03.")
    assert r[textes[1]] == ("Contrôle réalisé à la suite d'un prélèvement conforme. "
                            "Cependant, de la chlore.")
    assert r[textes[2]] == textes[2]  # « de la » : deux vrais mots, jamais soudés


def test_conclusion_reparee_dans_les_prelevements(lignes, perimetre):
    for l in lignes:
        l["conclusion_conformite_prelevement"] = "Eau conforme pour l'ensemble des paramè tres."
    lignes[0]["code_prelevement"] = "AUTRE"
    lignes[0]["conclusion_conformite_prelevement"] = "Mesure des paramètres."
    r = nettoyer_lignes(lignes, perimetre)
    assert {p["conclusion_conformite_prelevement"] for p in r["prelevements"]} == {
        "Eau conforme pour l'ensemble des paramètres.", "Mesure des paramètres."}
    assert r["resume"]["nb_conclusions_reparees"] == 1


@pytest.mark.parametrize("modif, motif", [
    ({"code_commune": "  "}, "champ_obligatoire_vide:code_commune"),
    ({"date_prelevement": "pas-une-date"}, "date_invalide"),
    ({"date_prelevement": "2025-12-31T10:00:00Z"}, "date_hors_fenetre"),
    ({"code_departement": "56"}, "hors_departement"),
])
def test_lignes_rejetees_avec_motif(lignes, perimetre, modif, motif):
    lignes[0].update(modif)
    r = nettoyer_lignes(lignes, perimetre)
    assert r["resume"]["rejets_par_motif"] == {motif: 1}
    assert r["resume"]["nb_analyses"] == len(lignes) - 1


def test_attributs_prelevement_incoherents_detectes(lignes, perimetre):
    for l in lignes:
        l["code_prelevement"] = "P1"
    lignes[1]["conformite_limites_pc_prelevement"] = "N"
    r = nettoyer_lignes(lignes, perimetre)
    assert r["resume"]["nb_prelevements_attributs_incoherents"] == 1


def test_doublons_exacts_et_conflictuels_ecartes_avec_motif(lignes, perimetre):
    copie = dict(lignes[0])
    conflit = {**lignes[1], "resultat_alphanumerique": "999"}
    r = nettoyer_lignes([*lignes, copie, conflit], perimetre)
    assert r["resume"]["nb_analyses"] == len(lignes)
    assert r["resume"]["rejets_par_motif"] == {"doublon_exact": 1, "doublon_conflictuel": 1}
    assert r["resume"]["nb_doublons_exacts"] == r["resume"]["nb_doublons_conflictuels"] == 1
    assert len({a["cle_analyse"] for a in r["mesures"]}) == len(r["mesures"])


def test_doublon_avec_espaces_parasites_reste_exact(lignes, perimetre):
    copie = {**lignes[0], "libelle_parametre": f"  {lignes[0]['libelle_parametre']} "}
    r = nettoyer_lignes([*lignes, copie], perimetre)
    assert r["resume"]["rejets_par_motif"] == {"doublon_exact": 1}


def test_etoile_mesures_rattachees_a_une_station_et_un_parametre(lignes, perimetre):
    r = nettoyer_lignes(lignes, perimetre)
    (station,) = r["stations"]
    assert station["code_station"] == "R:035000534:35260"
    assert station["type_station"] == "reseau" and station["code_installation"] is None
    assert {p["code_parametre"] for p in r["parametres"]} == {l["code_parametre"] for l in lignes}
    assert {m["code_station"] for m in r["mesures"]} == {station["code_station"]}
    assert r["prelevements"][0]["code_station"] == station["code_station"]
    assert "conformite_limites_bact_prelevement" not in r["mesures"][0]  # grain prélèvement


def test_station_installation_amont_par_commune(lignes, perimetre):
    for l in lignes:
        l["code_installation_amont"], l["nom_installation_amont"] = "I9", "Usine"
    lignes[0]["code_prelevement"], lignes[0]["code_commune"] = "P2", "35238"
    r = nettoyer_lignes(lignes, perimetre)
    assert {s["code_station"] for s in r["stations"]} == {"I:I9:35260", "I:I9:35238"}
    assert all(s["type_station"] == "installation" and s["code_reseau"] is None
               for s in r["stations"])


def test_station_indeterminee_rejetee(lignes, perimetre):
    lignes[0]["reseaux"] = []
    lignes[1]["reseaux"] = [{"code": "R1"}, {"code": "R2"}]
    r = nettoyer_lignes(lignes, perimetre)
    assert r["resume"]["rejets_par_motif"] == {"station_indeterminee": 2}


def test_dimension_garde_la_derniere_version_et_signale_le_changement(lignes, perimetre):
    lignes[0]["date_prelevement"] = "2026-01-05T08:00:00Z"
    lignes[0]["code_prelevement"] = "P_ANCIEN"
    lignes[0]["nom_distributeur"] = "ANCIEN EXPLOITANT"
    lignes[0]["reseaux"] = [{"code": "035000534", "nom": "ANCIEN NOM UDI"}]
    r = nettoyer_lignes(lignes, perimetre)
    (station,) = r["stations"]
    assert station["nom_distributeur"] == lignes[1]["nom_distributeur"]  # le plus récent
    assert station["nom_reseau"] == lignes[1]["reseaux"][0]["nom"]
    # changement d'exploitant signalé ; un renommage d'UDI seul ne l'est pas
    assert r["resume"]["nb_stations_attributs_variables"] == 1


def test_categorie_vide_devient_categorie_explicite(lignes, perimetre):
    lignes[0]["nom_distributeur"] = "  "
    for l in lignes:
        l["conformite_references_pc_prelevement"] = None
    r = nettoyer_lignes(lignes, perimetre)
    assert {p["conformite_references_pc_prelevement"] for p in r["prelevements"]} == {"NR"}
    assert r["resume"]["categories_non_renseignees"] == {
        "nom_distributeur": 1, "conformite_references_pc_prelevement": len(lignes)}


def test_absence_structurelle_reste_nulle():
    ligne = {"code_installation_amont": None, "limite_qualite_parametre": None,
             "nom_uge": "UGE", "conformite_limites_bact_prelevement": "C"}
    vides = completer_categories(ligne)
    assert ligne["code_installation_amont"] is None and ligne["limite_qualite_parametre"] is None
    assert ligne["nom_commune"] == NON_RENSEIGNE and "nom_uge" not in vides


@pytest.mark.parametrize("se, unite, valeur, attendu", [
    ("PH", "unité pH", 7.8, False), ("PH", "unité pH", 15.0, True),
    ("TEAU", "°C", -0.5, False), ("TEAU", "°C", 55.0, True),
    ("NO3", "mg/L", -1.0, True), ("NO3", "mg/L", 0.0, False),
    ("ILANG", "SANS OBJET", -0.3, False), ("NO3", "mg/L", None, False),
])
def test_hors_bornes(se, unite, valeur, attendu):
    assert hors_bornes(se, unite, valeur) is attendu


def test_valeur_impossible_rejetee_avec_motif(lignes, perimetre):
    lignes[0]["resultat_alphanumerique"] = "-7,3"  # TAC négatif
    r = nettoyer_lignes(lignes, perimetre)
    assert r["resume"]["rejets_par_motif"] == {"valeur_hors_bornes": 1}
    assert r["resume"]["statuts_resultat"]["quantifie"] == 2


def test_valeur_atypique_signalee_mais_gardee():
    mesures = [{"cle_analyse": f"k{i}", "code_parametre": "P", "code_prelevement": f"p{i}",
                "statut_resultat": "quantifie", "valeur_numerique": 1.0 + (i % 5) / 10}
               for i in range(30)]
    mesures[0]["valeur_numerique"] = 50.0
    atypiques = valeurs_atypiques(mesures)
    assert [a["cle_analyse"] for a in atypiques] == ["k0"]
    assert valeurs_atypiques(mesures[:10]) == []  # trop peu de valeurs pour juger


def test_geographie_commune_limitrophe_expliquee_ou_incoherente():
    base = {"code_departement": "35", "code_reseau": None, "nom_commune": "PLOUASNE"}
    stations = [
        {**base, "code_station": "I:035000085:22208", "code_commune": "22208",
         "code_installation": "035000085"},  # usine gérée par le 35 : normal
        {**base, "code_station": "I:022000001:22208", "code_commune": "22208",
         "code_installation": "022000001"},  # rien ne rattache la ligne au 35
        {**base, "code_station": "R:035000001:35238", "code_commune": "35238",
         "code_installation": None, "code_reseau": "035000001", "nom_commune": "RENNES"},
        {**base, "code_station": "R:035000002:35238", "code_commune": "35238",
         "code_installation": None, "code_reseau": "035000002", "nom_commune": "RENES"},
    ]
    g = controler_geographie(stations)
    assert g["stations_commune_limitrophe"] == ["I:035000085:22208"]
    assert g["stations_geo_incoherentes"] == ["I:022000001:22208"]
    assert g["communes_noms_multiples"] == ["35238"]


def test_station_divergente_dans_un_prelevement_detectee(lignes, perimetre):
    for l in lignes:
        l["code_prelevement"] = "P1"
    lignes[1]["reseaux"] = [{"code": "035000999", "nom": "AUTRE UDI"}]
    r = nettoyer_lignes(lignes, perimetre)
    assert len({m["code_station"] for m in r["mesures"]}) == 2
    assert r["resume"]["prelevements_attributs_incoherents"] == ["P1"]
