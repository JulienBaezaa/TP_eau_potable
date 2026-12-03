# Partie 2 : cahier des charges du pipeline (DAG)

> **Objectif** : un DAG Airflow lisible, découpé en tâches cohérentes, qui collecte,
> fiabilise et charge les données sans intervention manuelle, et qu'on peut relancer
> sans corrompre la base.
>
> Les décisions s'appuient sur l'exploration : [01_source_donnees.md §8](01_source_donnees.md#8-conséquences-pour-la-conception-du-pipeline-partie-2).

## 1. Vue d'ensemble

```mermaid
flowchart LR
    A[verifier_source] --> B[extraire_brut]
    B --> C[nettoyer]
    C --> D[controler_qualite]
    D --> E[charger_sqlite]
    E --> F[publier_indicateurs]
    B -. pages JSON .-> RAW[(data/raw)]
    C -. JSON Lines .-> CLEAN[(data/clean)]
    E -. tables .-> DB[(data/eau_potable.db)]
```

| | |
|---|---|
| DAG | `qualite_eau_potable` (`dags/qualite_eau_potable.py`) |
| Planification | `0 6 1 * *` : le 1er de chaque mois à 6 h (Europe/Paris) |
| `catchup` | `False` : pas de rattrapage, la fenêtre est fixée par la configuration, pas par la date d'exécution |
| `max_active_runs` | 1 : SQLite n'accepte qu'un écrivain à la fois |
| Retries par défaut | 2, délai 2 min avec backoff exponentiel ; timeout de 20 min par tâche |
| XCom | uniquement des **chemins de lots** et des compteurs, jamais les données |

Le fichier du DAG ne contient que l'orchestration. Toute la logique vit dans le paquet
`dags/eau_potable/`, testable sans Airflow (`pytest`). Le paquet est exclu de l'analyse
des DAG par `dags/.airflowignore`.

## 2. Tâches

| Tâche | Module | Entrée → sortie | Échoue si… | Retries |
|---|---|---|---|---|
| `verifier_source` | `extraction.verifier_source` | périmètre → `count` | périmètre invalide (6 à 12 mois, 1 département), source injoignable, `count = 0` | 3 |
| `extraire_brut` | `extraction.extraire_brut` | API → `data/raw/<lot>/page_NNNN.json` + `manifest.json` | 4xx, 5xx persistants, `count` qui change entre pages, `Σ lignes ≠ count` | 2 |
| `nettoyer` | `nettoyage.nettoyer_lot` | lot brut → `data/clean/<lot>/*.jsonl` + `resume.json` | lot brut illisible | 0 (déterministe) |
| `controler_qualite` | `qualite.controler_lot` | lot nettoyé → `rapport_qualite.json` | un contrôle **critique** échoue (§5) | 0 (déterministe) |
| `charger_sqlite` | `chargement.charger_lot` | lot validé → base SQLite | lot non accepté, erreur SQL (rollback) | 2 |
| `publier_indicateurs` | `indicateurs.publier_indicateurs` | base → tables `ind_*` | erreur SQL (rollback) | 2 |

`<lot>` vaut `<département>_<date_min>_<date_max>/<run_id>` : chaque exécution a son propre
dossier, ce qui garde l'historique et permet de rejouer une étape sur un lot donné.

## 3. Accès à la source

* **Pagination** : boucle sur `page` avec `size = 5000` ; arrêt sur `next = null`, garde-fou si `data` est vide.
* **Retries HTTP** (`hubeau_client.get_json`) : 4 tentatives, backoff 5 s → 10 s → 20 s sur
  429, 500, 502, 503, 504, timeout et erreur de connexion. Une 4xx (hors 429) échoue tout de suite.
* **Cohérence** : `count` doit rester identique sur toutes les pages (sinon la source a bougé
  pendant l'extraction et la pagination par décalage a pu sauter ou dupliquer des lignes), et
  le total reçu doit être égal à `count`.
* **Atomicité** : écriture dans `<lot>.tmp` puis renommage. Un lot partiel n'est jamais visible.
* Deux niveaux de retry se complètent : le client absorbe les erreurs ponctuelles (502 isolé),
  Airflow relance la tâche entière en cas de panne plus longue.

## 4. Nettoyage (zone nettoyée)

| Transformation | Pourquoi |
|---|---|
| Espaces normalisés, chaîne vide → `null` | La conclusion ARS contient des espaces et coupures parasites |
| `date_prelevement` sans `Z`, + `date_jour` et `mois` | Le `Z` est décoratif (heures de bureau locales) ; `mois` sert aux indicateurs mensuels |
| `statut_resultat` ∈ {`quantifie`, `inferieur_seuil`, `superieur_seuil`, `qualitatif`, `non_mesure`, `inconnu`} | `resultat_numerique = 0` veut dire « < seuil » dans 63,7 % des lignes |
| `valeur_numerique` (NULL si sans objet) et `seuil` | Seule valeur agrégeable ; « <0,020 » donne `seuil = 0.02` et pas de valeur |
| `cle_analyse` = SHA-1 de `code_prelevement|code_parametre|code_lieu_analyse|code_commune` | Clé technique issue de Q2 |
| Découpage en trois jeux : analyses, prélèvements, prélèvement × réseau | Trois grains distincts ; `reseaux` est N-N et ne doit pas multiplier les analyses |
| Lignes inexploitables → `rejets.jsonl` avec un motif | Champ obligatoire vide, date invalide ou hors fenêtre, autre département |

Résultat sur le périmètre réel : 22 037 quantifiés, 44 078 inférieurs au seuil, 16 supérieurs,
2 976 qualitatifs, 75 non mesurés, **0 inconnu, 0 rejet**.

## 5. Contrôles de qualité

| Contrôle | Niveau | Règle |
|---|---|---|
| `lot_non_vide` | critique | au moins 1 analyse |
| `volume_egal_count_api` | critique | lignes brutes = `count` annoncé |
| `taux_rejet_pct` | critique | ≤ 1 % (`EAU_TAUX_REJET_MAX_PCT`) |
| `unicite_cle_analyse` | critique | 0 doublon de `cle_analyse` |
| `domaine_conformite` | critique | valeurs dans {C, N, D, S, vide} |
| `attributs_prelevement_constants` | critique | date, commune et conformité identiques sur toutes les lignes d'un prélèvement |
| `domaine_type_parametre` / `domaine_lieu_analyse` | critique | {N, O} / {T, L} |
| `taux_resultat_non_interprete_pct` | critique | ≤ 0,5 % de `inconnu` (nouveau format de résultat) |
| `taux_non_mesure_pct` | avertissement | ≤ 1 % de « N.M. » |

Un contrôle critique en échec arrête le DAG **avant** le chargement : la base garde son état
précédent, cohérent. Le rapport est conservé dans tous les cas, puis copié dans
`journal_chargements.rapport_qualite` quand le lot est chargé.

## 6. Chargement idempotent

Le chargement **remplace atomiquement la fenêtre**. Dans une seule transaction SQLite, il
supprime les prélèvements du département et de la fenêtre, avec leurs analyses, réseaux et rejets,
puis insère le lot (upsert sur la clé primaire). Conséquences :

* relancer le DAG donne exactement le même contenu (vérifié : 2 chargements = 69 182 analyses) ;
* les corrections de l'ARS remplacent les anciennes valeurs, et les lignes supprimées à la source disparaissent ;
* un échec en cours de chargement fait un rollback, sans état intermédiaire ;
* chaque chargement ajoute une ligne à `journal_chargements` (run, volumes, rapport qualité).

Le schéma (`dags/eau_potable/sql/schema.sql`) est une première version, **à affiner en partie 3**.

## 7. Indicateurs

`publier_indicateurs` exécute dans une transaction tous les fichiers `dags/eau_potable/sql/indicateurs/*.sql`
(ordre alphabétique). Chaque fichier reconstruit une table `ind_*`. Ajouter un indicateur
(partie 4) revient à ajouter un fichier SQL, sans toucher au DAG.
Exemple fourni : `ind_conformite_commune` (taux de conformité aux limites, au grain prélèvement, hors « S »).

## 8. Exploitation

| Besoin | Commande |
|---|---|
| Lancer Airflow | `docker compose up -d`, puis http://localhost:8080 |
| Déclencher | bouton ▶ sur `qualite_eau_potable`, ou `docker exec tp-eau-airflow airflow dags trigger qualite_eau_potable` |
| Simuler une panne de la source | `HUBEAU_BASE_URL=https://url-invalide.example docker compose up -d` puis déclencher : `verifier_source` échoue après ses retries, rien n'est chargé |
| Changer de périmètre | `EAU_CODE_DEPARTEMENT=23 EAU_NOM_DEPARTEMENT=Creuse docker compose up -d` |
| Tests unitaires | `pip install -r requirements-dev.txt && pytest` |

## 9. Limites

* Airflow `standalone` (un conteneur, SQLite, accès admin sans mot de passe) : configuration de TP, pas de production.
* Les zones brute et nettoyée ne sont jamais purgées : prévoir une rétention si le DAG tourne longtemps.
* Si la source change pendant l'extraction, la tâche échoue puis est relancée, mais rien ne garantit
  qu'une nouvelle tentative tombe sur une source stable.
* Les seuils de qualité (1 %, 0,5 %) sont des choix d'équipe, pas des normes.
