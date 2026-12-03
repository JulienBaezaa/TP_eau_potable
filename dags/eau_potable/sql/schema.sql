-- Base finale SQLite. Trois grains distincts (docs/01_source_donnees.md Q1) :
--   prelevements        1 ligne = 1 prélèvement (porte la conformité ARS)
--   fact_analyses_eau   1 ligne = 1 paramètre mesuré à 1 lieu lors d'1 prélèvement
--   prelevement_reseau  1 ligne = 1 prélèvement × 1 unité de distribution (N-N)

CREATE TABLE IF NOT EXISTS prelevements (
    code_prelevement                        TEXT PRIMARY KEY,
    date_prelevement                        TEXT NOT NULL,  -- heure locale, ISO 8601
    date_jour                               TEXT NOT NULL,
    mois                                    TEXT NOT NULL,  -- AAAA-MM
    code_departement                        TEXT NOT NULL,
    nom_departement                         TEXT,
    code_commune                            TEXT NOT NULL,
    nom_commune                             TEXT,
    nom_uge                                 TEXT,
    nom_distributeur                        TEXT,
    nom_moa                                 TEXT,
    code_installation_amont                 TEXT,
    nom_installation_amont                  TEXT,
    conformite_limites_bact_prelevement     TEXT CHECK (conformite_limites_bact_prelevement IN ('C','N','D','S')),
    conformite_limites_pc_prelevement       TEXT CHECK (conformite_limites_pc_prelevement IN ('C','N','D','S')),
    conformite_references_bact_prelevement  TEXT CHECK (conformite_references_bact_prelevement IN ('C','N','D','S')),
    conformite_references_pc_prelevement    TEXT CHECK (conformite_references_pc_prelevement IN ('C','N','D','S')),
    conclusion_conformite_prelevement       TEXT,
    run_id                                  TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_prelevements_perimetre
    ON prelevements (code_departement, date_jour);
CREATE INDEX IF NOT EXISTS ix_prelevements_commune ON prelevements (code_commune);

CREATE TABLE IF NOT EXISTS fact_analyses_eau (
    cle_analyse                  TEXT PRIMARY KEY,  -- sha1(prélèvement|paramètre|lieu|commune)
    code_prelevement             TEXT NOT NULL REFERENCES prelevements (code_prelevement),
    code_parametre               TEXT NOT NULL,
    code_parametre_se            TEXT,
    code_parametre_cas           TEXT,
    libelle_parametre            TEXT,
    code_type_parametre          TEXT NOT NULL CHECK (code_type_parametre IN ('N','O')),
    code_lieu_analyse            TEXT NOT NULL CHECK (code_lieu_analyse IN ('T','L')),
    code_commune                 TEXT NOT NULL,
    reference_analyse            TEXT,
    resultat_alphanumerique      TEXT,
    resultat_numerique           REAL,  -- valeur source, 0 si « <seuil » : ne pas agréger
    statut_resultat              TEXT NOT NULL CHECK (statut_resultat IN
        ('quantifie','inferieur_seuil','superieur_seuil','qualitatif','non_mesure','inconnu')),
    valeur_numerique             REAL,  -- valeur exploitable, NULL si sans objet
    seuil                        REAL,  -- seuil de quantification ou de comptage
    code_unite                   TEXT NOT NULL,
    libelle_unite                TEXT,
    limite_qualite_parametre     TEXT,
    reference_qualite_parametre  TEXT,
    run_id                       TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_analyses_prelevement ON fact_analyses_eau (code_prelevement);
CREATE INDEX IF NOT EXISTS ix_analyses_parametre ON fact_analyses_eau (code_parametre);

CREATE TABLE IF NOT EXISTS prelevement_reseau (
    code_prelevement  TEXT NOT NULL REFERENCES prelevements (code_prelevement),
    code_reseau       TEXT NOT NULL,
    nom_reseau        TEXT,
    debit             TEXT,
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
