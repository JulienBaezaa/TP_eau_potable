-- Base finale SQLite : un modèle en étoile (docs/03_modele_donnees.md).
--
--   dim_station ──┐                    ┌── dim_parametre
--                 ├── fact_mesure ─────┘
--                 └── fact_prelevement ── prelevement_reseau (liaison N-N)
--
--   fact_mesure        1 ligne = 1 paramètre mesuré à 1 lieu (terrain/labo) lors d'1 prélèvement
--   fact_prelevement   1 ligne = 1 prélèvement ; porte la conformité ARS, publiée à CE grain
--   dim_station        1 ligne = 1 point de prélèvement reconstitué : ouvrage × commune
--   dim_parametre      1 ligne = 1 paramètre Sandre
--   prelevement_reseau 1 ligne = 1 prélèvement × 1 unité de distribution (UDI)
--
-- Les dimensions sont partagées entre fenêtres : mises à jour (dernière version connue),
-- jamais purgées. Les faits sont remplacés par fenêtre (chargement idempotent).

CREATE TABLE IF NOT EXISTS dim_station (
    code_station       TEXT PRIMARY KEY,  -- « R:<UDI>:<commune> » ou « I:<installation>:<commune> »
    type_station       TEXT NOT NULL CHECK (type_station IN ('reseau', 'installation')),
    code_departement   TEXT NOT NULL,
    nom_departement    TEXT,
    code_commune       TEXT NOT NULL,
    nom_commune        TEXT,
    code_reseau        TEXT,  -- UDI, si type_station = 'reseau'
    nom_reseau         TEXT,  -- dernier libellé connu (l'ARS renomme des UDI)
    code_installation  TEXT,  -- si type_station = 'installation'
    nom_installation   TEXT,
    nom_uge            TEXT,
    nom_distributeur   TEXT,
    nom_moa            TEXT,
    CHECK ((type_station = 'reseau') = (code_reseau IS NOT NULL)),
    CHECK ((type_station = 'installation') = (code_installation IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS ix_station_commune ON dim_station (code_departement, code_commune);

CREATE TABLE IF NOT EXISTS dim_parametre (
    code_parametre               TEXT PRIMARY KEY,  -- code Sandre
    code_parametre_se            TEXT,
    code_parametre_cas           TEXT,
    libelle_parametre            TEXT,
    code_type_parametre          TEXT NOT NULL CHECK (code_type_parametre IN ('N','O')),
    limite_qualite_parametre     TEXT,  -- seuils publiés, informatifs (pas de seuil inventé)
    reference_qualite_parametre  TEXT
);

CREATE TABLE IF NOT EXISTS fact_prelevement (
    code_prelevement                        TEXT PRIMARY KEY,
    code_station                            TEXT NOT NULL REFERENCES dim_station (code_station),
    date_prelevement                        TEXT NOT NULL,  -- heure locale, ISO 8601
    date_jour                               TEXT NOT NULL,
    mois                                    TEXT NOT NULL,  -- AAAA-MM
    conformite_limites_bact_prelevement     TEXT CHECK (conformite_limites_bact_prelevement IN ('C','N','D','S','NR')),
    conformite_limites_pc_prelevement       TEXT CHECK (conformite_limites_pc_prelevement IN ('C','N','D','S','NR')),
    conformite_references_bact_prelevement  TEXT CHECK (conformite_references_bact_prelevement IN ('C','N','D','S','NR')),
    conformite_references_pc_prelevement    TEXT CHECK (conformite_references_pc_prelevement IN ('C','N','D','S','NR')),
    conclusion_conformite_prelevement       TEXT,
    run_id                                  TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_prelevement_station ON fact_prelevement (code_station, date_jour);
CREATE INDEX IF NOT EXISTS ix_prelevement_date ON fact_prelevement (date_jour);

CREATE TABLE IF NOT EXISTS fact_mesure (
    cle_analyse              TEXT PRIMARY KEY,  -- sha1(prélèvement|paramètre|lieu|commune)
    code_prelevement         TEXT NOT NULL REFERENCES fact_prelevement (code_prelevement),
    code_station             TEXT NOT NULL REFERENCES dim_station (code_station),
    code_parametre           TEXT NOT NULL REFERENCES dim_parametre (code_parametre),
    date_jour                TEXT NOT NULL,
    code_lieu_analyse        TEXT NOT NULL CHECK (code_lieu_analyse IN ('T','L')),
    reference_analyse        TEXT,
    resultat_alphanumerique  TEXT,
    resultat_numerique       REAL,  -- valeur source, 0 si « <seuil » : ne pas agréger
    statut_resultat          TEXT NOT NULL CHECK (statut_resultat IN
        ('quantifie','inferieur_seuil','superieur_seuil','qualitatif','non_mesure','inconnu')),
    valeur_numerique         REAL,  -- valeur exploitable, NULL si sans objet
    seuil                    REAL,  -- seuil de quantification ou de comptage
    code_unite               TEXT NOT NULL,
    libelle_unite            TEXT,
    run_id                   TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_mesure_prelevement ON fact_mesure (code_prelevement);
CREATE INDEX IF NOT EXISTS ix_mesure_parametre ON fact_mesure (code_parametre);
CREATE INDEX IF NOT EXISTS ix_mesure_station ON fact_mesure (code_station);

CREATE TABLE IF NOT EXISTS prelevement_reseau (
    code_prelevement  TEXT NOT NULL REFERENCES fact_prelevement (code_prelevement),
    code_reseau       TEXT NOT NULL,
    nom_reseau        TEXT,
    debit_pct         REAL,  -- part du débit de l'installation vers cette UDI, en %
    PRIMARY KEY (code_prelevement, code_reseau)
);

CREATE TABLE IF NOT EXISTS rejets (
    run_id            TEXT NOT NULL,
    code_departement  TEXT NOT NULL,
    date_min          TEXT NOT NULL,
    date_max          TEXT NOT NULL,
    motif             TEXT NOT NULL,
    ligne_brute       TEXT NOT NULL  -- JSON
);

-- 1 ligne = 1 exécution du DAG, réussie ou non (écrite même en cas d'échec).
CREATE TABLE IF NOT EXISTS run_audit (
    run_id                  TEXT PRIMARY KEY,
    debut_utc               TEXT,
    fin_utc                 TEXT NOT NULL,
    code_departement        TEXT NOT NULL,
    date_min                TEXT NOT NULL,
    date_max                TEXT NOT NULL,
    statut                  TEXT NOT NULL CHECK (statut IN ('succes', 'echec')),
    source_donnees          TEXT,  -- 'api' ou 'rejeu:<run_id du lot rejoué>'
    tache_en_echec          TEXT,
    statut_qualite          TEXT,  -- accepte / rejete / NULL si non évalué
    controles_en_echec      TEXT,  -- noms des contrôles critiques en échec
    nb_lignes_annoncees     INTEGER,  -- count de l'API
    nb_lignes_extraites     INTEGER,
    nb_lignes_transformees  INTEGER,
    nb_lignes_rejetees      INTEGER,
    nb_lignes_chargees      INTEGER,
    etats_taches            TEXT NOT NULL  -- JSON {tâche: état}
);

-- Vues de consultation (dénormalisées) : pour interroger sans écrire les jointures.
-- Elles ne stockent rien ; les tables de l'étoile restent la seule source.
DROP VIEW IF EXISTS v_prelevements;
CREATE VIEW v_prelevements AS
SELECT p.code_prelevement, p.code_station, s.type_station, p.date_prelevement, p.date_jour,
       p.mois, s.code_departement, s.nom_departement, s.code_commune, s.nom_commune,
       s.code_reseau, s.nom_reseau, s.code_installation, s.nom_installation,
       s.nom_uge, s.nom_distributeur, s.nom_moa,
       p.conformite_limites_bact_prelevement, p.conformite_limites_pc_prelevement,
       p.conformite_references_bact_prelevement, p.conformite_references_pc_prelevement,
       p.conclusion_conformite_prelevement, p.run_id
FROM fact_prelevement p JOIN dim_station s USING (code_station);

DROP VIEW IF EXISTS v_mesures;
CREATE VIEW v_mesures AS
SELECT m.cle_analyse, m.code_prelevement, m.code_station, m.date_jour, p.mois,
       s.code_departement, s.code_commune, s.nom_commune,
       m.code_parametre, d.code_parametre_se, d.code_parametre_cas, d.libelle_parametre,
       d.code_type_parametre, m.code_lieu_analyse, m.reference_analyse,
       m.resultat_alphanumerique, m.resultat_numerique, m.statut_resultat,
       m.valeur_numerique, m.seuil, m.code_unite, m.libelle_unite,
       d.limite_qualite_parametre, d.reference_qualite_parametre, m.run_id
FROM fact_mesure m
JOIN fact_prelevement p USING (code_prelevement)
JOIN dim_station s ON s.code_station = m.code_station
JOIN dim_parametre d USING (code_parametre);
