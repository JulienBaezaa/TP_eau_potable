# Partie 3 : modèle de données

> Le modèle a été défini **avant** le chargement, à partir des grains observés à l'exploration
> ([01_source_donnees.md](01_source_donnees.md) Q1 et Q2). Une seule source de vérité pour le
> DDL : `dags/eau_potable/sql/schema.sql` (tables détaillées et audit) et
> `dags/eau_potable/sql/agregats/*.sql` (tables agrégées).

## 1. Zones de données (bronze → silver → gold)

| Zone | Emplacement | Format | Contenu | Rôle |
|---|---|---|---|---|
| Brute (bronze) | `data/raw/<dépt>_<début>_<fin>/<run_id>/` | JSON | `page_NNNN.json` (réponse API telle quelle) + `manifest.json` (requête, `count`, pages, horodatage) | Rejouer le nettoyage sans réinterroger l'API ; preuve de ce qui a été reçu |
| Nettoyée (silver) | `data/clean/<dépt>_<début>_<fin>/<run_id>/` | **Parquet** typé (zstd) | `analyses.parquet`, `prelevements.parquet`, `prelevement_reseau.parquet`, `rejets.parquet`, `resume.json`, `rapport_qualite.json`, `chargement.json` | Données typées et dédoublonnées, rejets motivés, diagnostic sans base Airflow |
| Analyse (gold) | `data/eau_potable.db` | SQLite | tables ci-dessous | Base interrogeable par les agents |

Chaque exécution a son propre dossier : on peut comparer deux exécutions fichier par fichier.

## 2. Schéma

```mermaid
erDiagram
    prelevements ||--o{ fact_analyses_eau : "1 prélèvement, ~68 analyses"
    prelevements ||--o{ prelevement_reseau : "1 à 7 UDI"
    prelevements {
        TEXT code_prelevement PK
        TEXT date_prelevement
        TEXT mois
        TEXT code_commune
        TEXT conformite_limites_bact_prelevement
        TEXT conformite_limites_pc_prelevement
        TEXT conformite_references_bact_prelevement
        TEXT conformite_references_pc_prelevement
    }
    fact_analyses_eau {
        TEXT cle_analyse PK
        TEXT code_prelevement FK
        TEXT code_parametre
        TEXT code_lieu_analyse
        TEXT statut_resultat
        REAL valeur_numerique
        TEXT code_unite
    }
    prelevement_reseau {
        TEXT code_prelevement PK
        TEXT code_reseau PK
        TEXT debit
    }
    agg_qualite_commune {
        TEXT code_commune PK
        TEXT type_periode PK
        TEXT periode PK
    }
    agg_parametres {
        TEXT code_parametre PK
        TEXT type_periode PK
        TEXT periode PK
    }
    run_audit {
        TEXT run_id PK
        TEXT statut
        INTEGER nb_lignes_extraites
        INTEGER nb_lignes_chargees
    }
    rejets {
        TEXT run_id
        TEXT motif
        TEXT ligne_brute
    }
```

## 3. Tables, grains et clés

| Table | Grain (1 ligne =) | Clé | Lignes (35, S1 2026) | Alimentée par |
|---|---|---|---|---|
| `fact_analyses_eau` | 1 paramètre mesuré à 1 lieu (terrain ou labo) lors d'1 prélèvement, sur 1 commune | `cle_analyse` = SHA-1(`code_prelevement`, `code_parametre`, `code_lieu_analyse`, `code_commune`) | 69 182 | `charger_sqlite` |
| `prelevements` | 1 prélèvement | `code_prelevement` | 1 023 | `charger_sqlite` |
| `prelevement_reseau` | 1 prélèvement × 1 unité de distribution (UDI) | (`code_prelevement`, `code_reseau`) | 1 185 | `charger_sqlite` |
| `rejets` | 1 ligne brute écartée | — (journal) | 0 | `charger_sqlite` |
| `agg_qualite_commune` | 1 commune × 1 période | (`code_departement`, `code_commune`, `type_periode`, `periode`) | 1 081 | `construire_agregats` |
| `agg_parametres` | 1 paramètre × 1 période | (`code_departement`, `code_parametre`, `type_periode`, `periode`) | 2 745 | `construire_agregats` |
| `run_audit` | 1 exécution du DAG (réussie **ou** en échec) | `run_id` | 1 par exécution | `auditer_execution` |

**Période** : `type_periode = 'mois'` avec `periode = 'AAAA-MM'`, ou `type_periode = 'total'`
avec `periode = 'total'` pour toute la fenêtre. La ligne `total` est indispensable : un nombre
de **paramètres ou communes distincts** ne s'additionne pas d'un mois à l'autre.

### Pourquoi séparer `prelevements` de `fact_analyses_eau` ?

La source répète les 4 champs de conformité et la conclusion ARS sur **chaque** analyse
d'un prélèvement (dénormalisation). Les garder dans la table de faits pousserait à compter des
non-conformités **au grain ligne**, ce qui les surestime d'un facteur 100 environ (586 lignes « N »
pour 3 prélèvements non conformes). La conformité vit donc **uniquement** dans `prelevements`.
On peut toujours retrouver le grain demandé par l'énoncé (analyse + date + territoire +
conformité) par jointure sur `code_prelevement`.

### Pourquoi une table `prelevement_reseau` ?

`reseaux` est une liste (1 à 7 UDI par prélèvement). L'aplatir dans la table de faits
multiplierait les analyses ; la stocker en JSON la rendrait inexploitable en SQL.

## 4. Champs principaux

### `fact_analyses_eau`

| Champ | Type | Description |
|---|---|---|
| `cle_analyse` | TEXT | Clé technique (hash de la clé métier, voir Q2) |
| `code_prelevement` | TEXT | Prélèvement parent → `prelevements` |
| `code_parametre`, `libelle_parametre` | TEXT | Paramètre Sandre (405 sur le périmètre) |
| `code_type_parametre` | TEXT | `N` quantitatif, `O` qualitatif |
| `code_lieu_analyse` | TEXT | `T` terrain, `L` laboratoire |
| `resultat_alphanumerique` | TEXT | Résultat tel que publié (« <0,020 », « 8,1 », « Aspect normal ») : **source de vérité** |
| `resultat_numerique` | REAL | Valeur source, **0 si « <seuil » ou qualitatif** : ne pas agréger |
| `statut_resultat` | TEXT | `quantifie`, `inferieur_seuil`, `superieur_seuil`, `qualitatif`, `non_mesure`, `inconnu` |
| `valeur_numerique` | REAL | Valeur exploitable, NULL si sans objet (« <seuil », qualitatif, N.M.) |
| `seuil` | REAL | Seuil de quantification (« <0,020 » → 0.02) ou de comptage (« >300 » → 300) |
| `code_unite`, `libelle_unite` | TEXT | Unité Sandre (21 unités, `X` = sans objet) |
| `limite_qualite_parametre`, `reference_qualite_parametre` | TEXT | Seuils publiés, **informatifs** (pas de seuil inventé) |
| `run_id` | TEXT | Exécution qui a chargé la ligne |

### `prelevements`

| Champ | Description |
|---|---|
| `date_prelevement`, `date_jour`, `mois` | Date-heure locale, jour, mois (AAAA-MM) |
| `code_departement`, `code_commune`, `nom_commune` | Territoire du point de surveillance |
| `nom_uge`, `nom_distributeur`, `nom_moa` | Gestion du service d'eau |
| `code_installation_amont` | Renseigné si prélèvement en station / captage |
| `conformite_limites_bact_prelevement` … `conformite_references_pc_prelevement` | `C` conforme, `N` non conforme, `D` dérogation, `S` sans objet, NULL |
| `conclusion_conformite_prelevement` | Texte ARS, affichage seulement |

### `agg_qualite_commune`

Volumes : `nb_prelevements`, `nb_analyses`, `nb_parametres_distincts`, `nb_resultats_quantifies`,
`nb_resultats_inferieurs_seuil`, `nb_resultats_non_mesures`.
Pour chacun des 4 indicateurs de conformité : `nb_evalues_*` (C + D + N), `nb_nc_*` (N) et
`taux_conformite_*_pct` = (évalués − N) / évalués. `nb_prelevements_nc_limites` compte les
prélèvements non conformes en bactériologie **ou** en physico-chimie.

### `agg_parametres`

`nb_analyses`, `nb_prelevements`, `nb_communes`, `couverture_communes_pct` (communes où le
paramètre est analysé / communes contrôlées sur la période), répartition par `statut_resultat`,
`taux_quantification_pct`, `unite`, `valeur_min_quantifiee` / `valeur_max_quantifiee` (seulement
si une seule unité), limites et références publiées.

### `run_audit`

`debut_utc`, `fin_utc`, périmètre, `statut` (`succes` / `echec`), `tache_en_echec`,
`statut_qualite`, `controles_en_echec`, et la chaîne de volumes
`nb_lignes_annoncees` → `nb_lignes_extraites` → `nb_lignes_transformees` + `nb_lignes_rejetees`
→ `nb_lignes_chargees`, plus `etats_taches` (JSON).

## 5. Règles d'intégrité garanties par le modèle

* Clés primaires sur toutes les tables détaillées ; clés étrangères actives (`PRAGMA foreign_keys`).
* `CHECK` sur les domaines : conformité ∈ {C, N, D, S}, type ∈ {N, O}, lieu ∈ {T, L}, statut de résultat.
* Le chargement vérifie, avant `COMMIT`, que la base contient exactement le lot validé
  (analyses, prélèvements, liens, rejets) ; sinon rollback.
* Les agrégats sont reconstruits intégralement à chaque exécution (`DROP` + `CREATE AS`) :
  ils ne peuvent pas diverger du détail.
