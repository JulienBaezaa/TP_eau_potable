import pytest

from eau_potable.nettoyage import interpreter_resultat, nettoyer_lignes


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
    assert {(x["code_prelevement"], x["code_reseau"]) for x in r["prelevement_reseau"]} == {
        ("P1", "R1"), ("P1", "R2")}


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
