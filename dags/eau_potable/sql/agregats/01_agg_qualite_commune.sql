-- agg_qualite_commune : 1 ligne = 1 commune × 1 période.
-- Période : un mois (type_periode = 'mois', periode = 'AAAA-MM') ou toute la
-- fenêtre chargée (type_periode = 'total', periode = 'total').
-- Conformité comptée au grain PRÉLÈVEMENT ; dénominateur = prélèvements évalués
-- (C, D ou N). « S » (sans objet) et « NR » (non renseigné) sont exclus. « D » (dérogation) est
-- compté conforme, comme le fait l'ARS.
DROP TABLE IF EXISTS agg_qualite_commune;
CREATE TABLE agg_qualite_commune AS
WITH periodes AS (
    SELECT code_prelevement, 'mois' AS type_periode, mois AS periode FROM fact_prelevement
    UNION ALL
    SELECT code_prelevement, 'total', 'total' FROM fact_prelevement
),
prel AS (  -- conformité au grain prélèvement, territoire porté par la station
    SELECT pe.type_periode, pe.periode, s.code_departement, s.code_commune, s.nom_commune, p.*
    FROM periodes pe
    JOIN fact_prelevement p USING (code_prelevement)
    JOIN dim_station s USING (code_station)
),
conformite AS (
    SELECT
        code_departement, code_commune, type_periode, periode,
        MAX(nom_commune) AS nom_commune,
        COUNT(*) AS nb_prelevements,
        SUM(COALESCE(conformite_limites_bact_prelevement IN ('C', 'D', 'N'), 0)) AS nb_evalues_limites_bact,
        SUM(COALESCE(conformite_limites_bact_prelevement = 'N', 0)) AS nb_nc_limites_bact,
        SUM(COALESCE(conformite_limites_pc_prelevement IN ('C', 'D', 'N'), 0)) AS nb_evalues_limites_pc,
        SUM(COALESCE(conformite_limites_pc_prelevement = 'N', 0)) AS nb_nc_limites_pc,
        SUM(COALESCE(conformite_references_bact_prelevement IN ('C', 'D', 'N'), 0)) AS nb_evalues_references_bact,
        SUM(COALESCE(conformite_references_bact_prelevement = 'N', 0)) AS nb_nc_references_bact,
        SUM(COALESCE(conformite_references_pc_prelevement IN ('C', 'D', 'N'), 0)) AS nb_evalues_references_pc,
        SUM(COALESCE(conformite_references_pc_prelevement = 'N', 0)) AS nb_nc_references_pc,
        SUM(COALESCE(conformite_limites_bact_prelevement = 'N'
                     OR conformite_limites_pc_prelevement = 'N', 0)) AS nb_prelevements_nc_limites
    FROM prel
    GROUP BY code_departement, code_commune, type_periode, periode
),
analyses AS (
    SELECT
        p.code_departement, p.code_commune, p.type_periode, p.periode,
        COUNT(*) AS nb_analyses,
        COUNT(DISTINCT a.code_parametre) AS nb_parametres_distincts,
        SUM(a.statut_resultat = 'quantifie') AS nb_resultats_quantifies,
        SUM(a.statut_resultat = 'inferieur_seuil') AS nb_resultats_inferieurs_seuil,
        SUM(a.statut_resultat = 'non_mesure') AS nb_resultats_non_mesures
    FROM prel p JOIN fact_mesure a USING (code_prelevement)
    GROUP BY p.code_departement, p.code_commune, p.type_periode, p.periode
)
SELECT
    c.code_departement, c.code_commune, c.nom_commune, c.type_periode, c.periode,
    c.nb_prelevements, a.nb_analyses, a.nb_parametres_distincts,
    a.nb_resultats_quantifies, a.nb_resultats_inferieurs_seuil, a.nb_resultats_non_mesures,
    c.nb_evalues_limites_bact, c.nb_nc_limites_bact,
    ROUND(100.0 * (c.nb_evalues_limites_bact - c.nb_nc_limites_bact)
          / NULLIF(c.nb_evalues_limites_bact, 0), 2) AS taux_conformite_limites_bact_pct,
    c.nb_evalues_limites_pc, c.nb_nc_limites_pc,
    ROUND(100.0 * (c.nb_evalues_limites_pc - c.nb_nc_limites_pc)
          / NULLIF(c.nb_evalues_limites_pc, 0), 2) AS taux_conformite_limites_pc_pct,
    c.nb_evalues_references_bact, c.nb_nc_references_bact,
    ROUND(100.0 * (c.nb_evalues_references_bact - c.nb_nc_references_bact)
          / NULLIF(c.nb_evalues_references_bact, 0), 2) AS taux_conformite_references_bact_pct,
    c.nb_evalues_references_pc, c.nb_nc_references_pc,
    ROUND(100.0 * (c.nb_evalues_references_pc - c.nb_nc_references_pc)
          / NULLIF(c.nb_evalues_references_pc, 0), 2) AS taux_conformite_references_pc_pct,
    c.nb_prelevements_nc_limites
FROM conformite c
JOIN analyses a USING (code_departement, code_commune, type_periode, periode);

CREATE UNIQUE INDEX ux_agg_qualite_commune
    ON agg_qualite_commune (code_departement, code_commune, type_periode, periode);
