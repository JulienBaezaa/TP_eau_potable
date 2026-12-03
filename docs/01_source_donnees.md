# Partie 1 : source de données (jalon 1 « Explorer »)

> **Objectif du jalon** : comprendre la source **avant** d'écrire le DAG, c'est-à-dire
> le grain, la pagination, les champs clés, la volumétrie et les pièges.
> Critère de passage : *pagination et champs clés compris*.
>
> Tous les chiffres de ce document sont **reproductibles** : ils proviennent de
> `exploration/explore_api.py` (sortie : [`exploration_stats.json`](exploration_stats.json)),
> exécuté le **2026-12-03**.

## Sommaire

1. [Démarche d'exploration](#1-démarche-dexploration)
2. [Périmètre retenu](#2-périmètre-retenu)
3. [Présentation de la source](#3-présentation-de-la-source)
4. [Résultats de l'exploration](#4-résultats-de-lexploration)
5. [Dictionnaire des champs](#5-dictionnaire-des-champs)
6. [Réponses aux questions Q1 à Q4](#6-réponses-aux-questions-q1-à-q4)
7. [Précaution métier : conformité et seuils](#7-précaution-métier--conformité-et-seuils)
8. [Conséquences pour la conception du pipeline](#8-conséquences-pour-la-conception-du-pipeline-partie-2)
9. [Limites connues de la source](#9-limites-connues-de-la-source)
10. [Reproduire l'exploration](#10-reproduire-lexploration)

---

## 1. Démarche d'exploration

L'exploration s'est faite en trois temps : des appels manuels (curl et navigateur),
puis la lecture de la spécification OpenAPI de l'API, puis un script Python qui
télécharge **tout** le périmètre et le profile.

```mermaid
flowchart TD
    A["Appels manuels curl<br/>size=3, page=1"] --> B["Lecture de la structure JSON<br/>et des en-têtes HTTP"]
    B --> C["Spécification OpenAPI<br/>/qualite_eau_potable/api-docs"]
    C --> D["Choix du département<br/>(comptage de 8 départements)"]
    D --> E["Choix de la fenêtre<br/>(comptage mois par mois)"]
    E --> F["Tests aux limites<br/>size, page, bornes de dates"]
    F --> G["Script explore_api.py"]
    G --> G1["Échantillon brut<br/>data_sample/exemple_reponse_api.json"]
    G --> G2["Extraction complète paginée<br/>exploration/.cache/ (hors Git)"]
    G2 --> G3["Profilage : manquants, unités,<br/>conformité, clés, dates"]
    G3 --> H["docs/exploration_stats.json"]
    H --> I["Ce document :<br/>grain, clés, pagination, champs"]
    F -. "piège détecté :<br/>borne date_max" .-> J["Correction dans<br/>dags/eau_potable/config.py"]
    J --> G
```

| Étape | Action | Ce que l'on cherchait |
|---|---|---|
| 1 | `GET …/resultats_dis?code_departement=35&…&size=3&page=1` | Forme de la réponse, en-têtes, métadonnées de pagination |
| 2 | Lecture de `https://hubeau.eaufrance.fr/api/v1/qualite_eau_potable/api-docs` (Swagger 2.0) | Définition officielle de chaque champ et paramètre, valeurs de conformité possibles |
| 3 | `size=1&fields=code_prelevement` sur plusieurs départements et fenêtres | Volumétrie (`count`) sans télécharger les données |
| 4 | Variation de `size`, `page`, `date_max_prelevement` | Limites de pagination, comportement des bornes de dates |
| 5 | `python exploration/explore_api.py` | Profilage exhaustif et reproductible du périmètre |

---

## 2. Périmètre retenu

| Élément | Valeur | Où est-ce configuré ? |
|---|---|---|
| Département | **35, Ille-et-Vilaine** | `dags/eau_potable/config.py` (`PERIMETRE`) |
| Fenêtre | **du 2026-01-01 00:00:00 au 2026-06-30 23:59:59** (181 jours, 6 mois civils complets) | idem |
| Paramètres | **Tous** les paramètres analysés, **aucun filtre métier** | — |
| Volume attendu | **69 182 lignes**, 1 023 prélèvements, 405 paramètres, 312 communes | mesuré |

Le périmètre n'est défini **qu'à un seul endroit**, `dags/eau_potable/config.py`, et peut être
surchargé par variables d'environnement (`EAU_CODE_DEPARTEMENT`, `EAU_DATE_MIN`, `EAU_DATE_MAX`).
La fonction `valider_perimetre()` refuse une fenêtre hors de l'intervalle 6 à 12 mois ou une liste de départements.

### 2.1 Pourquoi l'Ille-et-Vilaine (35) ?

Nous avons compté les lignes de 8 départements sur une même fenêtre de 6 mois (2025-12 à 2026-05) :

| Dépt | 01 | 05 | 15 | 23 | **35** | 48 | 69 | 974 |
|---|---|---|---|---|---|---|---|---|
| Lignes | 86 099 | 50 282 | 32 012 | 22 526 | **70 567** | 31 414 | 51 984 | 55 996 |

* **Volume adapté** : environ 70 000 lignes, soit 14 pages de 5 000. C'est assez pour que la
  pagination soit réellement testée (exigence « ne pas supposer que tout tient dans une réponse »)
  tout en restant léger (environ 100 Mo de JSON, téléchargés en 20 s environ).
* **Territoire varié** : 312 communes couvertes, 12 distributeurs (SPL Eau du Bassin Rennais, SAUR,
  Veolia…), des prélèvements en distribution et en sortie de station. Les indicateurs par commune et par
  paramètre ont donc du sens.
* **Présence de non-conformités réelles** (4 prélèvements non conformes aux limites, 48 aux
  références physico-chimiques). Les indicateurs de conformité ne sont donc pas triviaux.

### 2.2 Pourquoi janvier à juin 2026 ?

Comptage mois par mois sur le département 35 (appels du 2026-12-03) :

| Mois | 2025-10 | 2025-11 | 2025-12 | 2026-01 | 2026-02 | 2026-03 | 2026-04 | 2026-05 | 2026-06 | 2026-07 | 2026-08 | 2026-09 | 2026-10 | 2026-11 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Lignes | 11 667 | 8 783 | 11 353 | 12 427 | 11 744 | 12 819 | 11 147 | 11 062 | 9 714* | 10 531 | 12 128 | 11 721 | **0** | **0** |

\* comptage fait avec une borne « date seule », qui exclut le dernier jour (voir §4.4) ; la valeur corrigée de juin est 9 968.

* Les mois d'octobre et novembre 2026 sont **vides** : la source est publiée avec **au moins
  deux mois de décalage**. Une fenêtre qui finirait trop près d'aujourd'hui serait incomplète.
* Nous avons choisi une fenêtre qui se termine **5 mois avant l'exploration**. Les données sont
  stables (corrections tardives peu probables) et la fenêtre couvre exactement 6 mois **civils complets**,
  ce qui donne des indicateurs mensuels comparables, sans mois partiel.
* 181 jours correspond au minimum de 6 mois demandé ; on peut l'étendre à 12 mois via `EAU_DATE_MAX`
  sans changer le code.

### 2.3 Pourquoi aucun filtre sur les paramètres ?

L'énoncé demande « tous les paramètres sauf justification d'un filtre métier ». Nous n'avons trouvé
aucune justification : les 405 paramètres tiennent dans le volume, et filtrer biaiserait
les indicateurs « paramètres suivis » et « couverture ». Les paramètres qualitatifs
(`code_type_parametre = O`, par ex. « Aspect », « Couleur ») sont **conservés** mais devront être
traités à part : leur `resultat_numerique` vaut 0 et n'a aucun sens (§4.6).

---

## 3. Présentation de la source

| | |
|---|---|
| Producteur | Ministère chargé de la Santé, ARS, base **SISE-Eaux** (contrôle sanitaire officiel) |
| Diffuseur | Hub'Eau (OFB / BRGM), API REST publique, sans authentification |
| Documentation | https://hubeau.eaufrance.fr/page/api-qualite-eau-potable |
| Spécification machine | https://hubeau.eaufrance.fr/api/v1/qualite_eau_potable/api-docs (Swagger 2.0) |
| Endpoint utilisé | `GET https://hubeau.eaufrance.fr/api/v1/qualite_eau_potable/resultats_dis` |
| Formats | JSON (utilisé), CSV (`resultats_dis.csv`) |
| Description officielle | « Prélèvements, résultats d'analyses et conclusions sanitaires issus du contrôle sanitaire de l'eau distribuée **commune par commune** » |

### 3.1 Paramètres de requête utilisés

| Paramètre | Valeur envoyée | Rôle |
|---|---|---|
| `code_departement` | `35` | Département **gestionnaire** (DD-ARS) de l'installation et du prélèvement |
| `date_min_prelevement` | `2026-01-01T00:00:00` | `date_prelevement >= borne` |
| `date_max_prelevement` | `2026-06-30T23:59:59` | `date_prelevement <= borne` (**heure obligatoire**, voir §4.4) |
| `size` | `5000` | Lignes par page (défaut API : 20) |
| `page` | `1, 2, …` | Numéro de page (commence à 1) |

Autres paramètres disponibles mais non utilisés : `code_commune`, `code_parametre`, `code_reseau`,
`code_lieu_analyse`, `conformite_*`, `borne_inf/sup_resultat`, `fields` (expérimental) et `sort`
(`asc`/`desc` sur `date_prelevement`, **`desc` par défaut**).

### 3.2 Codes HTTP

| Code | Signification officielle | Observé |
|---|---|---|
| `200` | « OK, tous les résultats sont présents dans la réponse » | non observé sur notre périmètre |
| `206` | Partial Content : réponse paginée | **sur toutes les pages, y compris la dernière** |
| `400` | Requête invalide (corps JSON `field_errors`) | ex. `size=0` → `"doit être supérieur ou égal à 1"` |
| `500` | Erreur serveur | — |
| `502` | Proxy Error (page HTML, pas JSON) | **intermittent** sur des requêtes valides (plusieurs fois pendant les tests manuels), qui réussissent quand on les relance |

---

## 4. Résultats de l'exploration

### 4.1 Structure de la réponse

Exemple complet conservé dans [`data_sample/exemple_reponse_api.json`](../data_sample/exemple_reponse_api.json)
(5 lignes seulement, 10 Ko). Version abrégée :

```json
{
  "count": 69182,
  "first": "…/resultats_dis?code_departement=35&…&page=1&size=5",
  "last":  "…/resultats_dis?code_departement=35&…&page=13837&size=5",
  "prev":  null,
  "next":  "…/resultats_dis?code_departement=35&…&page=2&size=5",
  "api_version": "v1",
  "data": [
    {
      "code_departement": "35",
      "nom_departement": "Ille-et-Vilaine",
      "code_prelevement": "03500179912",
      "code_parametre": "1302",
      "code_parametre_se": "PH",
      "code_parametre_cas": null,
      "libelle_parametre": "pH",
      "code_type_parametre": "N",
      "code_lieu_analyse": "T",
      "resultat_alphanumerique": "8,1",
      "resultat_numerique": 8.1,
      "libelle_unite": "unité pH",
      "code_unite": "264",
      "limite_qualite_parametre": null,
      "reference_qualite_parametre": ">=6,5 et <=9 unité pH",
      "code_commune": "35260",
      "nom_commune": "SAINT-CHRISTOPHE-DES-BOIS",
      "nom_distributeur": "SAUR 35",
      "date_prelevement": "2026-06-30T14:10:00Z",
      "conclusion_conformite_prelevement": "Eau d'alimentation conforme aux exigences de qualité en vigueur pour l'ensemble des paramètres mesurés.",
      "conformite_limites_bact_prelevement": "C",
      "conformite_limites_pc_prelevement": "C",
      "conformite_references_bact_prelevement": "C",
      "conformite_references_pc_prelevement": "C",
      "reference_analyse": null,
      "code_installation_amont": null,
      "reseaux": [{ "code": "035004230", "nom": "CEBR_VILLEJEAN/…" }]
    }
  ]
}
```

En plus du JSON, l'en-tête HTTP `Link` (RFC 8288) donne les mêmes URLs `first`, `last` et `next`.

### 4.2 Volumétrie du périmètre

| Mesure | Valeur |
|---|---|
| `count` annoncé par l'API | **69 182** |
| Lignes réellement reçues | **69 182** (écart 0) |
| Pages (size = 5 000) | 14 (13 × 5 000 + 4 182) |
| Durée d'extraction complète | environ 20 s (hors erreurs 502) |
| Taille brute JSON | environ 101 Mo |
| Colonnes | 32 (dont 1 liste imbriquée `reseaux`) |
| Prélèvements distincts | 1 023 |
| Paramètres distincts | 405 |
| Communes distinctes | 312 |
| Paramètres par prélèvement | min 2, **médiane 30**, max 381 |

Lignes par mois : 2026-01 : 12 427, 2026-02 : 11 744, 2026-03 : 12 834, 2026-04 : 11 147,
2026-05 : 11 062, 2026-06 : 9 968.

> Le nombre de lignes dépend surtout du **type de prélèvement** : un contrôle de routine
> mesure environ 30 paramètres, un bilan complet avec pesticides en mesure jusqu'à 381.
> Pour compter des « contrôles », il faudra donc compter des **prélèvements**, pas des lignes.

### 4.3 Pagination

Constats :

* La pagination fonctionne par **numéro de page** (`page`, `size`), pas par curseur.
* `count` donne le total **et reste le même sur toutes les pages** d'une même extraction.
* `next` vaut **`null` sur la dernière page** ; `prev` vaut `null` sur la première.
* Le code HTTP **ne permet pas** de détecter la dernière page : elle renvoie `206`, comme les autres.
* `size=20000` et `page=14` (avec `size=5000`) sont acceptés : nous n'avons pas atteint de limite de profondeur
  sur ce volume.
* Aucun doublon ni aucune ligne manquante entre pages : la somme des pages est égale à `count`, la clé (§6, Q2) est
  unique et il n'y a aucune ligne identique en double.
* L'ordre par défaut est `date_prelevement desc`. Les données sont paginées par décalage (offset) : si une ligne
  est ajoutée pendant l'extraction, les pages suivantes se décalent (voir Q16, à traiter en partie 2).

### 4.4 Bornes de dates : piège identifié et corrigé

La spécification annonce le format `YYYY-MM-DD hh:mm:ss`. Tests réalisés :

| `date_min_prelevement` | `date_max_prelevement` | `count` | Interprétation |
|---|---|---|---|
| `2026-01-01` | `2026-06-30` | 68 928 | borne max lue comme `2026-06-30T00:00:00` : **le 30 juin est exclu** |
| `2026-01-01` | `2026-06-30 23:59:59` (espace) | 68 928 | l'heure est **ignorée silencieusement** |
| `2026-01-01` | `2026-06-30T23:59:59` (ISO) | **69 182** | correct : le 30 juin est inclus |
| `2026-06-30` | `2026-07-01` | 254 | confirme qu'il y a 254 lignes le 30 juin |

Avec une borne « date seule », on aurait perdu **254 lignes (8 prélèvements) sans aucune erreur**.
Le correctif est centralisé dans `Perimetre.as_api_params()` : nous envoyons toujours
`AAAA-MM-JJT00:00:00` et `AAAA-MM-JJT23:59:59`.

Les dates renvoyées ont toutes le format ISO 8601 avec le suffixe `Z`, par exemple `2026-06-30T14:10:00Z`.
Sur le périmètre : **0 date invalide, 0 date hors fenêtre**, de 2026-01-05T09:58 à 2026-06-30T14:10.

> Les heures observées (toutes entre 08:00 et 15:59 « Z ») correspondent aux heures de bureau **locales**. Le suffixe `Z`
> est donc probablement décoratif : nous traiterons les dates comme heure locale sans conversion,
> ce qui ne change rien au découpage par jour ou par mois.

### 4.5 Valeurs manquantes

| Colonne | % manquant | Explication |
|---|---|---|
| `libelle_parametre_web` | **100 %** | Jamais renseigné : colonne inutilisable |
| `reference_qualite_parametre` | 80,38 % | Seuls certains paramètres ont une référence de qualité |
| `code_installation_amont`, `nom_installation_amont` | 77,33 % | Renseignés **uniquement** quand le prélèvement est fait en amont de la distribution (station, captage) |
| `limite_qualite_parametre` | 41,32 % | Seuls certains paramètres ont une limite réglementaire |
| `code_parametre_cas` | 34,57 % | Pas de numéro CAS pour les paramètres non chimiques (bactéries, pH…) |
| `reference_analyse` | 11,08 % | **Vide pour toutes les analyses terrain** (`T` : 7 665 lignes) et renseigné pour toutes les analyses labo (`L` : 61 517) |
| `resultat_numerique` | 0,11 % (76 lignes) | 75 paramètres « N.M. » (non mesuré, par ex. Dicofol, PFBA) et 1 résultat qualitatif |
| Toutes les autres | 0 % | — |

Ces absences sont **structurelles**, pas des défauts : ce ne sont pas des lignes à rejeter.
Les contrôles de taux de manquants (partie 2) porteront donc sur les colonnes qui ne doivent
jamais être vides : clé, date, commune, paramètre et unité.

### 4.6 Résultats et unités

Deux colonnes de résultat coexistent et **ne disent pas la même chose** :

| Cas | `resultat_alphanumerique` | `resultat_numerique` | Lignes | Sens |
|---|---|---|---|---|
| Valeur quantifiée | `"8,1"`, `"0"` | `8.1`, `0.0` | 22 037 | Mesure réelle (virgule décimale dans le texte). Dont 4 650 **vrais zéros** (`"0"`, par ex. 0 E. coli/100 mL) |
| **Inférieur au seuil de quantification** | `"<0,020"`, `"<SEUIL"`… | **`0.0`** | 44 078 (**63,7 %**) | Le paramètre a été recherché et **n'a pas été quantifié**. Ce **n'est pas** « 0 » |
| Supérieur au seuil de comptage | `">300"` | 300 | 16 | Bactéries aérobies : dénombrement saturé |
| Paramètre qualitatif (`code_type_parametre = O`) | `"Aspect normal"`, `"Aucun changement anormal"`, `"Eau agressive"` | `0.0` (1 cas `null`) | 2 976 | Le nombre 0 n'a **aucun sens** |
| Non mesuré | `"N.M."` | `null` | 75 | Analyse prévue mais non réalisée |

**Conséquence majeure** : calculer une moyenne sur `resultat_numerique` brut serait faux, car 63,7 % des
valeurs sont des « < seuil » codés en 0, **indiscernables numériquement des vrais zéros**. Seul le texte permet de les distinguer. La transformation (partie 2) devra créer un indicateur
`statut_resultat` ∈ {`quantifie`, `inferieur_seuil`, `superieur_seuil`, `qualitatif`, `non_mesure`}
à partir du texte (lien direct avec la question Q13).

**Unités** : 21 unités distinctes, avec une **relation 1-1** entre `code_unite` (code Sandre) et
`libelle_unite` (aucun code avec plusieurs libellés). Aucune ligne n'a de résultat numérique sans unité.
Unités les plus fréquentes : µg/L (42 546 lignes, surtout des pesticides), mg/L (5 646),
n/(100mL) (3 436, bactériologie), `X` = « SANS OBJET » (2 976, exactement les paramètres
qualitatifs), mg(Cl2)/L (chlore), unité pH, °C, °f (dureté), n/mL, NFU (turbidité), µS/cm…

**Paramètres** : 405 codes, avec une relation 1-1 entre `code_parametre` (Sandre) et `libelle_parametre`.

### 4.7 Champs de conformité

Les quatre indicateurs `conformite_*_prelevement` sont définis **au niveau du prélèvement** et
**recopiés sur chacune de ses lignes**. Nous l'avons vérifié : aucun prélèvement n'a de
valeurs de conformité différentes d'une ligne à l'autre.

Valeurs possibles selon la spécification : *vide* / `C` conforme / `N` non conforme /
`D` conforme dans le cadre d'une dérogation / `S` sans objet (aucun paramètre du type
considéré n'a été mesuré).

Distribution **au grain prélèvement** (1 023 prélèvements), le seul qui ait un sens :

| Indicateur | C | N | S | D | vide |
|---|---|---|---|---|---|
| `limites_bact` (bactériologie, limites) | 866 | **1** | 156 | 0 | 0 |
| `limites_pc` (physico-chimie, limites) | 1 020 | **3** | 0 | 0 | 0 |
| `references_bact` (bactériologie, références) | 861 | 6 | 156 | 0 | 0 |
| `references_pc` (physico-chimie, références) | 975 | 48 | 0 | 0 | 0 |

À titre de comparaison, **au grain ligne** on trouverait 586 lignes « N » pour `limites_pc` : 3 prélèvements
non conformes pèsent 586 lignes parce qu'il s'agit de bilans complets. **Compter les lignes
surestimerait la non-conformité d'un facteur 100 environ.**

S'y ajoute `conclusion_conformite_prelevement`, le texte libre de l'ARS (100 formulations
distinctes, par ex. « … conforme … Cependant, il convient de signaler la présence de traces de pesticides »).
Il est utile pour l'affichage mais **inexploitable pour le calcul** (formulations variables, espaces et coupures
de mots parasites).

`limite_qualite_parametre` (58,7 % des lignes) et `reference_qualite_parametre` (19,6 %)
donnent, **sous forme de texte**, le seuil en vigueur pour le paramètre, par ex. `"<=50 mg/L"`
(nitrates), `"<=0 n/(100mL)"` (E. coli), `">=6,5 et <=9 unité pH"`.

### 4.8 Champ imbriqué `reseaux`

`reseaux` est une **liste** d'objets `{code, nom, debit?}` qui décrit les unités de distribution (UDI)
concernées par le prélèvement :

| Nombre de réseaux par ligne | 1 | 2 | 3 | 4 | 5 | 6 | 7 |
|---|---|---|---|---|---|---|---|
| Lignes | 50 535 | 10 006 | 3 138 | 1 238 | 3 390 | 22 | 853 |

`debit` (par ex. `"70 %"`) n'apparaît que pour les prélèvements faits en amont (station de traitement qui
alimente plusieurs UDI). Cette relation est **plusieurs-à-plusieurs**. Il ne faut pas l'aplatir dans la table de faits
(cela multiplierait les lignes) : il faut soit la stocker dans une table de liaison, soit l'écarter du modèle.

### 4.9 Doublons et cohérence

| Contrôle | Résultat |
|---|---|
| Lignes strictement identiques (toutes colonnes) | **0** |
| Prélèvement rattaché à plusieurs communes | **0** sur 1 023 |
| Prélèvement avec plusieurs dates | 0 |
| Prélèvement avec une conformité non constante | 0 |
| Code département ≠ 35 | 0 |

---

## 5. Dictionnaire des champs

Légende **Usage** : 🔑 clé · 📅 temps · 📍 territoire · 🧪 paramètre · 📏 résultat/unité ·
✅ conformité · 🏢 gestion · ❌ écarté. *Manq.* = % de valeurs manquantes sur le périmètre.

| Champ | Type | Manq. | Card. | Définition (spécification Hub'Eau) | Usage |
|---|---|---|---|---|---|
| `code_departement` | str | 0 % | 1 | Département gestionnaire (DD-ARS) de l'installation et du prélèvement | 📍 contrôle de périmètre |
| `nom_departement` | str | 0 % | 1 | Nom du département | 📍 |
| `code_prelevement` | str | 0 % | 1 023 | Code SISE-Eaux du prélèvement | 🔑 |
| `code_parametre` | str | 0 % | 405 | Code **Sandre** du paramètre | 🔑 🧪 |
| `code_parametre_se` | str | 0 % | 405 | Code SISE-Eaux du paramètre (par ex. `PH`, `TEAU`) | 🧪 |
| `code_parametre_cas` | str | 34,6 % | 347 | Numéro CAS (substances chimiques) | 🧪 optionnel |
| `libelle_parametre` | str | 0 % | 405 | Libellé du paramètre | 🧪 |
| `libelle_parametre_maj` | str | 0 % | 405 | Libellé en majuscules | ❌ redondant |
| `libelle_parametre_web` | – | 100 % | 0 | Libellé « grand public » | ❌ toujours vide |
| `code_type_parametre` | str | 0 % | 2 | `N` quantitatif / `O` qualitatif | 🧪 📏 |
| `code_lieu_analyse` | str | 0 % | 2 | `T` terrain / `L` laboratoire | 🔑 |
| `reference_analyse` | str | 11,1 % | 1 023 | Identifiant de l'analyse labo, vide si `T` | 🏢 traçabilité |
| `resultat_alphanumerique` | str | 0 % | 2 350 | Résultat texte (`<1`, `traces`, `50`…) | 📏 **source de vérité** |
| `resultat_numerique` | float | 0,1 % | 2 124 | Résultat numérique (0 si `<seuil` ou qualitatif !) | 📏 |
| `libelle_unite` | str | 0 % | 21 | Libellé de l'unité | 📏 |
| `code_unite` | str | 0 % | 21 | Code Sandre de l'unité (`X` = sans objet) | 📏 |
| `limite_qualite_parametre` | str | 41,3 % | 26 | Limite(s) de qualité en vigueur (texte) | ✅ informatif |
| `reference_qualite_parametre` | str | 80,4 % | 18 | Référence(s) de qualité en vigueur (texte) | ✅ informatif |
| `code_commune` | str | 0 % | 312 | Code INSEE de la commune du point de surveillance | 📍 🔑 |
| `nom_commune` | str | 0 % | 312 | Nom de la commune | 📍 |
| `nom_uge` | str | 0 % | 26 | Unité de gestion (service public de distribution) | 🏢 |
| `nom_distributeur` | str | 0 % | 12 | Organisme exploitant | 🏢 |
| `nom_moa` | str | 0 % | 21 | Maître d'ouvrage | 🏢 |
| `code_installation_amont` | str | 77,3 % | 30 | Installation amont si prélèvement hors réseau de distribution | 🏢 |
| `nom_installation_amont` | str | 77,3 % | 30 | Nom de cette installation | 🏢 |
| `date_prelevement` | str ISO 8601 | 0 % | 1 005 | Date et heure du prélèvement | 📅 |
| `conclusion_conformite_prelevement` | str | 0 % | 100 | Conclusion sanitaire (texte libre ARS) | ✅ affichage |
| `conformite_limites_bact_prelevement` | str | 0 % | 3 | C/N/D/S/vide, au grain prélèvement | ✅ |
| `conformite_limites_pc_prelevement` | str | 0 % | 2 | idem, physico-chimie | ✅ |
| `conformite_references_bact_prelevement` | str | 0 % | 3 | idem, références bactériologiques | ✅ |
| `conformite_references_pc_prelevement` | str | 0 % | 2 | idem, références physico-chimiques | ✅ |
| `reseaux` | list | 0 % | 164 | UDI `{code, nom, debit}` | 🏢 relation N-N |

---

## 6. Réponses aux questions Q1 à Q4

### Q1. Quel est le grain d'une ligne renvoyée par l'API ?

> **Une ligne est le résultat d'un paramètre (`code_parametre`) mesuré à un lieu d'analyse
> (`code_lieu_analyse` : terrain ou laboratoire) lors d'un prélèvement (`code_prelevement`),
> réalisé à une date-heure donnée sur un point de surveillance situé dans une commune (`code_commune`).**

Précisions :

* Les champs `conformite_*` et `conclusion_*` ne sont **pas** au grain de la ligne mais au grain
  **prélèvement**. Ils sont répétés sur chaque ligne (dénormalisation).
* La liste `reseaux` est à un grain encore différent (prélèvement × UDI).
* Un même prélèvement peut porter **deux lignes pour le même paramètre** : en pratique le pH,
  mesuré sur le terrain **et** au laboratoire (858 cas). D'où la nécessité de `code_lieu_analyse` dans le grain.

### Q2. Quels champs peuvent constituer une clé métier ? Est-elle réellement unique ?

Clés candidates testées sur les 69 182 lignes :

| Clé candidate | Unique ? | Doublons | Cause |
|---|---|---|---|
| `code_prelevement` | ❌ | 1 023 clés | C'est le grain prélèvement (environ 68 lignes chacun) |
| `code_prelevement + code_parametre` | ❌ | 858 clés (1 716 lignes) | Le pH est mesuré à la fois en `T` et en `L` |
| `code_prelevement + code_parametre + code_commune` | ❌ | 858 clés | Même cause : la commune n'aide pas |
| **`code_prelevement + code_parametre + code_lieu_analyse`** | ✅ | 0 | — |
| `code_prelevement + code_parametre + code_lieu_analyse + code_commune` | ✅ | 0 | — |

`reference_analyse` ne convient pas : elle est vide pour toutes les analyses terrain et
identifie une analyse de laboratoire entière, pas un paramètre.

**Clé retenue** : `(code_prelevement, code_parametre, code_lieu_analyse, code_commune)`.

**Cette clé ne garantit pas l'unicité de façon absolue**, et voici pourquoi nous ajoutons quand même `code_commune` :

1. L'unicité n'est **constatée** que sur notre périmètre : l'API ne publie **aucune contrainte
   d'unicité**. C'est une observation empirique, pas une garantie du producteur.
2. Hub'Eau diffuse les données « **commune par commune** ». Sur d'autres départements ou
   d'autres périodes, un prélèvement pourrait être recopié pour chaque commune desservie. Ajouter
   `code_commune` ne coûte rien et protège de ce cas, même si nous ne l'avons pas observé (0 prélèvement multi-communes).
3. La clé n'identifie pas une **version** : si l'ARS corrige un résultat, la même clé revient
   avec une autre valeur. Le chargement devra donc **remplacer** (upsert) et non ajouter.

En conséquence, la clé technique de `fact_analyses_eau` sera un hash de ces 4 champs, et
**l'unicité sera contrôlée par une règle de qualité critique** (partie 2) au lieu d'être supposée.

### Q3. Comment l'API indique-t-elle qu'une page suivante existe ?

L'API l'indique de trois façons :

1. **Champ `next` du corps JSON** : il contient l'URL de la page suivante, ou **`null` sur la dernière page**.
   C'est le signal le plus fiable, et c'est notre condition d'arrêt.
2. **En-tête HTTP `Link`** avec `rel="next"` (et `rel="first"` / `rel="last"`), qui porte la même information.
3. **`count`** (total des lignes) : il permet de calculer le nombre de pages (`ceil(count / size)`) et de
   **vérifier** après l'extraction que `Σ lignes reçues == count`.

⚠️ Selon la spécification, `200` signifie « tous les résultats sont présents » et `206` signale une réponse partielle.
Mais **la dernière page renvoie aussi `206`** : le code HTTP ne permet pas de savoir s'il reste des pages.

Règle d'arrêt retenue pour la partie 2 : arrêter quand `next is null` **ou** quand `data` est vide (garde-fou
contre une boucle infinie), puis **échouer** si le nombre de lignes reçues ≠ `count`.

### Q4. Quels champs de résultat, d'unité et de conformité avez-vous identifiés ?

| Famille | Champs | Remarques |
|---|---|---|
| **Résultat** | `resultat_alphanumerique` (texte, source de vérité), `resultat_numerique` (float) | `0.0` signifie « < seuil » ou « qualitatif » ; `null` signifie « N.M. ». Il faut interpréter le texte (§4.6) |
| **Nature du résultat** | `code_type_parametre` (`N`/`O`), `code_lieu_analyse` (`T`/`L`) | Indispensables pour savoir si le numérique a un sens |
| **Unité** | `code_unite` (Sandre), `libelle_unite` | 21 unités, relation 1-1 ; `X` = sans objet |
| **Conformité (prélèvement)** | `conformite_limites_bact_prelevement`, `conformite_limites_pc_prelevement`, `conformite_references_bact_prelevement`, `conformite_references_pc_prelevement` | Valeurs C/N/D/S/vide ; **grain prélèvement** |
| **Conclusion (prélèvement)** | `conclusion_conformite_prelevement` | Texte libre ARS, pour l'affichage seulement |
| **Seuils publiés (paramètre)** | `limite_qualite_parametre`, `reference_qualite_parametre` | Texte (`"<=50 mg/L"`), informatif |

---

## 7. Précaution métier : conformité et seuils

* Nous **n'inventons aucun seuil sanitaire**. La qualification d'un prélèvement repose
  **uniquement** sur les quatre champs `conformite_*_prelevement` publiés par l'ARS, qui appliquent
  les limites et références « en vigueur au moment du prélèvement pour le type d'eau considéré ».
* **Limites de qualité** et **références de qualité** sont deux notions différentes. Les limites sont des
  seuils réglementaires sanitaires : un dépassement correspond à une non-conformité au sens strict. Les références
  sont des indicateurs de fonctionnement des installations (pH, chlore, équilibre calco-carbonique…). Nous les
  garderons séparées dans les indicateurs.
* Il n'existe **aucune conformité au grain de l'analyse** dans la source. Comparer nous-mêmes
  `resultat_numerique` au texte `limite_qualite_parametre` reviendrait à refaire le travail de l'ARS
  avec un parsing fragile : **nous ne le ferons pas**. Les champs de limite et de référence restent informatifs.
* `S` (sans objet) **n'est pas** une conformité : il ne doit figurer ni au numérateur ni au
  dénominateur d'un taux de conformité.
* Source officielle de la réglementation : arrêté du 11 janvier 2007 modifié, relatif aux limites et
  références de qualité des eaux destinées à la consommation humaine, et page du ministère de la Santé
  « Qualité de l'eau potable ».

---

## 8. Conséquences pour la conception du pipeline (partie 2)

| Constat d'exploration | Décision pour le DAG |
|---|---|
| Erreurs 502 intermittentes sur des requêtes valides | Retry avec backoff exponentiel sur 429/5xx, échec immédiat sur 400/404 (Q8) |
| Pages de 5 000 lignes en 1 à 2 s, pics plus longs | Timeout de 90 s par requête |
| `next = null` est le seul signal fiable de fin | Boucle sur `next`, garde-fou si `data` est vide, contrôle `Σ = count` |
| Borne `date_max` sans heure : le dernier jour est perdu sans erreur | Bornes ISO `T00:00:00` / `T23:59:59` centralisées dans `config.py` |
| `count` connu dès la 1re page | Le contrôle de la source peut vérifier `count > 0` avec `size=1` (appel quasi gratuit) |
| Clé unique = prélèvement + paramètre + lieu (+ commune) | Clé technique de la table de faits, contrôle d'unicité critique, upsert idempotent |
| Conformité au grain prélèvement | Indicateurs de conformité calculés au grain **prélèvement** (Q14) |
| 63,7 % de « < seuil » codés en 0 | Colonne dérivée `statut_resultat` ; pas de moyenne naïve |
| `reseaux` est une liste N-N | Table de liaison `prelevement_reseau` ou colonne JSON, mais jamais d'explosion de la table de faits |
| Valeurs C/N/S observées, D/vide possibles | Contrôle « valeurs de conformité ∈ {C, N, D, S, vide} », avec échec sur une valeur inconnue |
| Données publiées avec environ 2 mois de retard | Contrôle de la source : échouer si `count = 0` sur la fenêtre |

---

## 9. Limites connues de la source

* **Décalage de publication** d'au moins deux mois. Les données récentes sont absentes, et des corrections
  rétroactives sont possibles.
* **Unicité non garantie** par le producteur (voir Q2).
* **Pagination par décalage** : si des lignes sont insérées pendant l'extraction, des lignes peuvent être
  sautées ou dupliquées entre pages (Q16).
* **Fuseau horaire ambigu** : le suffixe `Z` est probablement local.
* **Instabilité du proxy** : erreurs 502 renvoyées en HTML et non en JSON.
* **Conclusions en texte libre** non normalisées (100 formulations, avec des coupures de mots).
* **Sens du `resultat_numerique`** dépendant du contexte (0 = non quantifié ou qualitatif).
* Le **département** filtré est le département *gestionnaire* (DD-ARS) : une commune limitrophe
  alimentée par un réseau géré par un autre département n'apparaît pas forcément.
* La couverture communale (312 communes) dépend du **plan de contrôle** : une commune sans
  prélèvement sur la période n'est pas une commune sans eau, ni une commune sans risque.

---

## 10. Reproduire l'exploration

```bash
# depuis la racine du projet
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

python exploration/explore_api.py            # environ 30 s ; réutilise le cache s'il existe
python exploration/explore_api.py --refresh  # force un nouveau téléchargement
```

| Sortie | Emplacement | Versionné ? |
|---|---|---|
| Échantillon brut (5 lignes + en-têtes) | `data_sample/exemple_reponse_api.json` | ✅ oui (10 Ko) |
| Statistiques de profilage | `docs/exploration_stats.json` | ✅ oui (16 Ko) |
| Extraction complète du périmètre | `exploration/.cache/*.json` | ❌ non (101 Mo, dans `.gitignore`) |

Appel manuel minimal pour vérifier la source :

```bash
curl -s "https://hubeau.eaufrance.fr/api/v1/qualite_eau_potable/resultats_dis?code_departement=35&date_min_prelevement=2026-01-01T00:00:00&date_max_prelevement=2026-06-30T23:59:59&size=1&page=1" \
  | python -m json.tool | head -20
```
