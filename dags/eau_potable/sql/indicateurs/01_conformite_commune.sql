-- Conformité aux limites de qualité par commune, au grain PRÉLÈVEMENT.
-- « S » (sans objet) n'entre ni au numérateur ni au dénominateur.
-- Exemple de référence pour la partie 4 : un fichier = une table ind_*.
DROP TABLE IF EXISTS ind_conformite_commune;
CREATE TABLE ind_conformite_commune AS
SELECT
    code_commune,
    nom_commune,
    COUNT(*) AS nb_prelevements,
    SUM(conformite_limites_bact_prelevement IN ('C', 'D', 'N')) AS nb_evalues_bact,
    SUM(conformite_limites_bact_prelevement = 'N') AS nb_non_conformes_bact,
    SUM(conformite_limites_pc_prelevement IN ('C', 'D', 'N')) AS nb_evalues_pc,
    SUM(conformite_limites_pc_prelevement = 'N') AS nb_non_conformes_pc,
    ROUND(100.0 * SUM(conformite_limites_bact_prelevement IN ('C', 'D'))
        / NULLIF(SUM(conformite_limites_bact_prelevement IN ('C', 'D', 'N')), 0), 2)
        AS taux_conformite_bact_pct,
    ROUND(100.0 * SUM(conformite_limites_pc_prelevement IN ('C', 'D'))
        / NULLIF(SUM(conformite_limites_pc_prelevement IN ('C', 'D', 'N')), 0), 2)
        AS taux_conformite_pc_pct
FROM prelevements
GROUP BY code_commune, nom_commune;
