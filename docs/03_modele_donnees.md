# Partie 3 : modèle de données

> Le modèle a été défini **avant** le chargement, à partir des grains observés à l'exploration
> ([01_source_donnees.md](01_source_donnees.md) Q1 et Q2). Une seule source de vérité pour le
> DDL : `dags/eau_potable/sql/schema.sql` (tables détaillées et audit) et
> `dags/eau_potable/sql/agregats/*.sql` (tables agrégées).

## 1. Zones de données (bronze → silver → gold)

| Zone | Emplacement | Format | Contenu | Rôle |
|---|---|---|---|---|
| Brute (bronze) | `data/raw/<dépt>_<début>_<fin>/<run_id>/` | JSON | `page_NNNN.json` (réponse API telle quelle) + `manifest.json` (requête, `count`, pages, horodatage) | Rejouer le nettoyage sans réinterroger l'API ; preuve de ce qui a été reçu |
| Nettoyée (silver) | `data/clean/<dépt>_<début>_<fin>/<run_id>/` | **Parquet** typé (zstd) | `mesures.parquet`, `prelevements.parquet`, `stations.parquet`, `parametres.parquet`, `prelevement_reseau.parquet`, `rejets.parquet`, `resume.json`, `rapport_qualite.json`, `chargement.json` | Données typées et dédoublonnées, rejets motivés, diagnostic sans base Airflow |
| Analyse (gold) | `data/eau_potable.db` | SQLite | tables ci-dessous | Base interrogeable par les agents |

Chaque exécution a son propre dossier : on peut comparer deux exécutions fichier par fichier.

## 2. Schéma : une étoile, plus les faits au grain prélèvement

```mermaid
erDiagram
    dim_station ||--o{ fact_mesure : "décrit"
    dim_parametre ||--o{ fact_mesure : "décrit"
    dim_station ||--o{ fact_prelevement : "décrit"
    fact_prelevement ||--o{ fact_mesure : "1 prélèvement, ~68 mesures"
    fact_prelevement ||--o{ prelevement_reseau : "1 à 7 UDI"
    fact_mesure {
        TEXT cle_analyse PK
        TEXT code_station FK
        TEXT code_parametre FK
        TEXT code_prelevement FK
        TEXT date_jour
        TEXT statut_resultat
        REAL valeur_numerique
        TEXT code_unite
    }
    dim_station {
        TEXT code_station PK
        TEXT type_station
        TEXT code_commune
        TEXT code_reseau
        TEXT code_installation
        TEXT nom_distributeur
    }
    dim_parametre {
        TEXT code_parametre PK
        TEXT libelle_parametre
        TEXT code_type_parametre
        TEXT limite_qualite_parametre
    }
    fact_prelevement {
        TEXT code_prelevement PK
        TEXT code_station FK
        TEXT date_prelevement
        TEXT mois
        TEXT conformite_limites_bact_prelevement
        TEXT conformite_limites_pc_prelevement
    }
    prelevement_reseau {
        TEXT code_prelevement PK
        TEXT code_reseau PK
        TEXT debit
    }
```

Hors schéma : `agg_qualite_commune`, `agg_parametres` (calculées depuis l'étoile), `rejets` et
`run_audit` (traçabilité), et deux **vues de consultation** `v_mesures` et `v_prelevements` qui
refont les jointures (elles ne stockent rien).

### Pourquoi une étoile ?

La table de faits `fact_mesure` ne garde que ce qui varie à chaque mesure (résultat, statut, unité,
lieu d'analyse). Ce qui décrit **où** et **quoi** est rangé une seule fois dans une dimension :

| Dimension | Membres (35, S1 2026) | Avant | Gain |
|---|---|---|---|
| `dim_station` | 360 | commune, UGE, exploitant… recopiés sur 69 182 lignes | analyses par station, par exploitant, par UDI sans `DISTINCT` |
| `dim_parametre` | 405 | libellé, type, limites recopiés sur 69 182 lignes | référentiel des paramètres réutilisable |

### Pourquoi une seconde table de faits `fact_prelevement` ?

La conformité ARS (4 indicateurs C/N/D/S et la conclusion) est publiée au grain **prélèvement**,
pas au grain mesure. Une étoile stricte à trois tables obligeait à la ranger :

* dans `fact_mesure` : chaque non-conformité serait comptée autant de fois que le prélèvement a
  d'analyses (586 lignes « N » pour 3 prélèvements non conformes, facteur ~100) ;
* dans `dim_station` : faux, la conformité change à chaque prélèvement.

`fact_prelevement` porte donc ces faits à leur grain et partage `dim_station` avec `fact_mesure`
(constellation de faits). `fact_mesure.code_prelevement` relie une mesure à son prélèvement.

### Qu'est-ce qu'une station ?

L'API ne publie **aucun code de point de surveillance**. La station est reconstituée à partir de
l'ouvrage prélevé et de la commune :

| `type_station` | Cas | Code | Membres |
|---|---|---|---|
| `reseau` | prélèvement sur le réseau : rattaché à **exactement une** UDI (914 prélèvements sur 914) | `R:<code UDI>:<code commune>` | 316 |
| `installation` | prélèvement en station de traitement ou captage (`code_installation_amont`) | `I:<code installation>:<code commune>` | 44 |

La commune fait partie de la clé : une UDI dessert plusieurs communes (61 UDI sur 91) et une même
installation a été prélevée dans plusieurs communes (3 cas). Un prélèvement réseau sans UDI, ou avec
plusieurs, est rejeté (`station_indeterminee`).

**Limite** : deux points distincts d'une même UDI dans une même commune sont confondus.

### Mise à jour des dimensions

Les dimensions sont **partagées entre fenêtres** : le chargement les met à jour (upsert) mais ne
les purge jamais, alors que les faits de la fenêtre sont remplacés. Chaque membre prend sa
**dernière version connue** (date de prélèvement la plus récente) : SCD de type 1. Un attribut
qui change dans la fenêtre (UGE, exploitant, libellé de paramètre) déclenche un **avertissement**
(`attributs_station_stables`, `attributs_parametre_stables`). Le nom de l'UDI est exclu de ce
contrôle : l'ARS renomme des UDI (21 stations sur le périmètre), sans que ce soit une anomalie.

### Pourquoi une table `prelevement_reseau` ?

Un prélèvement en installation amont alimente 1 à 7 UDI, avec une part de débit. L'aplatir dans
la table de faits multiplierait les mesures ; la stocker en JSON la rendrait inexploitable en SQL.

## 3. Tables, grains et clés

| Table | Grain (1 ligne =) | Clé | Lignes (35, S1 2026) | Alimentée par |
|---|---|---|---|---|
| `fact_mesure` | 1 paramètre mesuré à 1 lieu (terrain ou labo) lors d'1 prélèvement, sur 1 commune | `cle_analyse` = SHA-1(`code_prelevement`, `code_parametre`, `code_lieu_analyse`, `code_commune`) | 69 182 | `charger_sqlite` |
| `dim_station` | 1 point de prélèvement reconstitué (ouvrage × commune) | `code_station` | 360 | `charger_sqlite` |
| `dim_parametre` | 1 paramètre Sandre | `code_parametre` | 405 | `charger_sqlite` |
| `fact_prelevement` | 1 prélèvement | `code_prelevement` | 1 023 | `charger_sqlite` |
| `prelevement_reseau` | 1 prélèvement × 1 unité de distribution (UDI) | (`code_prelevement`, `code_reseau`) | 1 185 | `charger_sqlite` |
| `rejets` | 1 ligne brute écartée | — (journal) | 0 | `charger_sqlite` |
| `agg_qualite_commune` | 1 commune × 1 période | (`code_departement`, `code_commune`, `type_periode`, `periode`) | 1 081 | `construire_agregats` |
| `agg_parametres` | 1 paramètre × 1 période | (`code_departement`, `code_parametre`, `type_periode`, `periode`) | 2 745 | `construire_agregats` |
| `run_audit` | 1 exécution du DAG (réussie **ou** en échec) | `run_id` | 1 par exécution | `auditer_execution` |

**Période** : `type_periode = 'mois'` avec `periode = 'AAAA-MM'`, ou `type_periode = 'total'`
avec `periode = 'total'` pour toute la fenêtre. La ligne `total` est indispensable : un nombre
de **paramètres ou communes distincts** ne s'additionne pas d'un mois à l'autre.

Vérification du passage à l'étoile : sur le lot réel, `agg_qualite_commune` et `agg_parametres`
sont **identiques** ligne à ligne à celles de l'ancien modèle, et `v_mesures` restitue exactement
l'ancien détail dénormalisé.

## 4. Champs principaux

### `fact_mesure`

| Champ | Type | Description |
|---|---|---|
| `cle_analyse` | TEXT | Clé technique (hash de la clé métier, voir Q2) |
| `code_station` | TEXT | → `dim_station` |
| `code_parametre` | TEXT | → `dim_parametre` |
| `code_prelevement` | TEXT | → `fact_prelevement` (conformité, date-heure) |
| `date_jour` | TEXT | Jour du prélèvement (ISO 8601) |
| `code_lieu_analyse` | TEXT | `T` terrain, `L` laboratoire |
| `resultat_alphanumerique` | TEXT | Résultat tel que publié (« <0,020 », « 8,1 », « Aspect normal ») : **source de vérité** |
| `resultat_numerique` | REAL | Valeur source, **0 si « <seuil » ou qualitatif** : ne pas agréger |
| `statut_resultat` | TEXT | `quantifie`, `inferieur_seuil`, `superieur_seuil`, `qualitatif`, `non_mesure`, `inconnu` |
| `valeur_numerique` | REAL | Valeur exploitable, NULL si sans objet (« <seuil », qualitatif, N.M.) |
| `seuil` | REAL | Seuil de quantification (« <0,020 » → 0.02) ou de comptage (« >300 » → 300) |
| `code_unite`, `libelle_unite` | TEXT | Unité Sandre (21 unités, `X` = sans objet), attribut de la mesure |
| `run_id` | TEXT | Exécution qui a chargé la ligne |

### `dim_station`

| Champ | Description |
|---|---|
| `code_station`, `type_station` | Clé reconstituée et type (`reseau` / `installation`) |
| `code_departement`, `code_commune`, `nom_commune` | Territoire du point de prélèvement |
| `code_reseau`, `nom_reseau` | UDI (si `reseau`) ; dernier libellé connu |
| `code_installation`, `nom_installation` | Station de traitement ou captage (si `installation`) |
| `nom_uge`, `nom_distributeur`, `nom_moa` | Gestion du service d'eau |

### `dim_parametre`

| Champ | Description |
|---|---|
| `code_parametre`, `code_parametre_se`, `code_parametre_cas` | Codes Sandre, SISE-Eaux et CAS |
| `libelle_parametre` | Libellé (405 paramètres sur le périmètre) |
| `code_type_parametre` | `N` quantitatif, `O` qualitatif |
| `limite_qualite_parametre`, `reference_qualite_parametre` | Seuils publiés, **informatifs** (pas de seuil inventé) |

### `fact_prelevement`

| Champ | Description |
|---|---|
| `code_station` | → `dim_station` |
| `date_prelevement`, `date_jour`, `mois` | Date-heure locale, jour, mois (AAAA-MM) |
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

* Clés primaires sur toutes les tables détaillées ; clés étrangères actives entre faits et dimensions (`PRAGMA foreign_keys`).
* `CHECK` de cohérence de la station : `code_reseau` renseigné si et seulement si `type_station = 'reseau'`, idem pour l'installation.
* `CHECK` sur les domaines : conformité ∈ {C, N, D, S}, type ∈ {N, O}, lieu ∈ {T, L}, statut de résultat.
* Le chargement vérifie, avant `COMMIT`, que la base contient exactement le lot validé
  (mesures, prélèvements, stations et paramètres utilisés, liens, rejets) ; sinon rollback.
* Les agrégats sont reconstruits intégralement à chaque exécution (`DROP` + `CREATE AS`) :
  ils ne peuvent pas diverger du détail.
