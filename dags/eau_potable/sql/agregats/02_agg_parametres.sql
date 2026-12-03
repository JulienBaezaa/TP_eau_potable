-- agg_parametres : 1 ligne = 1 paramètre × 1 période (même convention de période
-- que agg_qualite_commune).
-- couverture_communes_pct = communes où le paramètre a été analysé / communes
-- ayant au moins un prélèvement sur la même période.
-- Les valeurs min/max ne portent que sur les résultats QUANTIFIÉS (« <seuil » n'a
-- pas de valeur) et ne sont calculées que si le paramètre a une seule unité.
DROP TABLE IF EXISTS agg_parametres;
CREATE TABLE agg_parametres AS
WITH periodes AS (
    SELECT code_prelevement, 'mois' AS type_periode, mois AS periode FROM prelevements
    UNION ALL
    SELECT code_prelevement, 'total', 'total' FROM prelevements
),
analyses AS (
    SELECT pe.type_periode, pe.periode, p.code_departement, p.code_commune, a.*
    FROM fact_analyses_eau a
    JOIN prelevements p USING (code_prelevement)
    JOIN periodes pe USING (code_prelevement)
),
communes_periode AS (
    SELECT code_departement, type_periode, periode,
           COUNT(DISTINCT code_commune) AS nb_communes_controlees
    FROM analyses
    GROUP BY code_departement, type_periode, periode
)
SELECT
    a.code_departement, a.code_parametre,
    MAX(a.libelle_parametre) AS libelle_parametre,
    MAX(a.code_type_parametre) AS code_type_parametre,
    a.type_periode, a.periode,
    COUNT(*) AS nb_analyses,
    COUNT(DISTINCT a.code_prelevement) AS nb_prelevements,
    COUNT(DISTINCT a.code_commune) AS nb_communes,
    ROUND(100.0 * COUNT(DISTINCT a.code_commune) / cp.nb_communes_controlees, 2)
        AS couverture_communes_pct,
    SUM(a.statut_resultat = 'quantifie') AS nb_quantifies,
    SUM(a.statut_resultat = 'inferieur_seuil') AS nb_inferieurs_seuil,
    SUM(a.statut_resultat = 'superieur_seuil') AS nb_superieurs_seuil,
    SUM(a.statut_resultat = 'qualitatif') AS nb_qualitatifs,
    SUM(a.statut_resultat = 'non_mesure') AS nb_non_mesures,
    ROUND(100.0 * SUM(a.statut_resultat = 'quantifie') / COUNT(*), 2) AS taux_quantification_pct,
    COUNT(DISTINCT a.code_unite) AS nb_unites,
    CASE WHEN COUNT(DISTINCT a.code_unite) = 1 THEN MAX(a.libelle_unite) END AS unite,
    CASE WHEN COUNT(DISTINCT a.code_unite) = 1 THEN
        MIN(CASE WHEN a.statut_resultat = 'quantifie' THEN a.valeur_numerique END)
    END AS valeur_min_quantifiee,
    CASE WHEN COUNT(DISTINCT a.code_unite) = 1 THEN
        MAX(CASE WHEN a.statut_resultat = 'quantifie' THEN a.valeur_numerique END)
    END AS valeur_max_quantifiee,
    MAX(a.limite_qualite_parametre) AS limite_qualite_publiee,
    MAX(a.reference_qualite_parametre) AS reference_qualite_publiee
FROM analyses a
JOIN communes_periode cp USING (code_departement, type_periode, periode)
GROUP BY a.code_departement, a.code_parametre, a.type_periode, a.periode;

CREATE UNIQUE INDEX ux_agg_parametres
    ON agg_parametres (code_departement, code_parametre, type_periode, periode);
