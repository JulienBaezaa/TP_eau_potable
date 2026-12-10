# Ouvrir le site

Le lien de quelqu'un d'autre ne marche pas chez toi.
`localhost` veut dire « mon ordinateur ».
Tu dois lancer le site sur le tien.

## 1. Ouvre le Terminal

- Clique la loupe en haut à droite du Mac.
- Tape `Terminal`.
- Appuie sur Entrée.
- Une fenêtre noire ou blanche s'ouvre. C'est normal. Tu vas coller des lignes dedans.

## 2. Va dans le bon dossier

- Dans le Finder, ouvre le dossier `TP_eau_potable`.
- Dedans, tu dois voir un dossier `visualisation`.
- Si tu ne le vois pas, tu n'es pas au bon endroit.
- Glisse le dossier `TP_eau_potable` dans la fenêtre Terminal.
- Le Terminal écrit un chemin. Appuie sur Entrée.

## 3. Le fichier des données

Dans le dossier `TP_eau_potable`, ouvre `data`.
Tu dois voir un fichier qui s'appelle exactement `eau_potable.db`.

Ce fichier n'est pas sur GitHub.
S'il n'est pas là, demande-le. On te l'envoie.
Pose-le dans `data`. Ne change pas son nom.

Sans ce fichier, le site s'ouvre mais il dit « Base introuvable ».

## 4. Lance le site

Copie, colle, Entrée :

```bash
./visualisation.sh
```

La première fois, le script installe ce qu'il faut. Ça peut prendre une minute.
Ne ferme pas la fenêtre. Les fois suivantes, le site s'ouvre tout de suite.

Le Terminal écrit une ligne :

```text
Local URL: http://localhost:8501
```

Le nombre à la fin peut être `8502`. Prends le nombre écrit.
Ne l'invente pas.

Ouvre Chrome ou Safari. Colle cette adresse. Entrée.

## 5. Laisse le Terminal ouvert

Tant que le site est ouvert, ne ferme pas le Terminal.
Si tu le fermes, le site s'arrête.

Pour l'arrêter : clique dans le Terminal, puis appuie sur `Ctrl` et `C` en même temps.

## Si ça coince

- Le Terminal demande un e-mail. N'écris rien. Appuie sur Entrée.
- La page dit « Base introuvable ». Le fichier `data/eau_potable.db` n'est pas là. Retourne à l'étape 3.
- `permission denied: ./visualisation.sh`. Tape `bash visualisation.sh` à la place.
- Une erreur rouge pendant l'installation. Envoie la photo du Terminal.
- `command not found: python3`. Ton Mac n'a pas Python. Dis-le, on le fera ensemble.
- Tu es dans `tp-eau-potables` sans le dossier `visualisation`. Remonte à l'étape 2.
