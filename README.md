# Prévision trimestrielle du parc mobile au Maroc

Contrôle Processus décisionnel Big Data · EMSI Rabat · 5ᵉ année IA et Data  
Enseignants : Pr. Boubker Sbihi et Pr. Ghizlane Bouahouat  
Groupe proposé : Najati Khouloud et Yasmine Ayat

## Sujet à faire valider

Avant le dépôt, transmettre aux enseignants les éléments demandés dans
`Fiche_Validation.txt` et confirmer que le jeu de données est disponible pour le groupe.

## Lancement local sous Windows

Installer Python 3.11 ou 3.12 et le JDK 17 ou 21. Vérifier avec `py --version` et
`java -version`. Si nécessaire, définir `JAVA_HOME` vers le dossier du JDK.
Dans PowerShell, ouvrir le dossier extrait contenant `app.py`, puis lancer :

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe app.py
```

Remplacer `-3.11` par `-3.12` si c'est la version installée. Ouvrir
<http://127.0.0.1:8050> et cliquer sur **Lancer le pipeline Spark**. Le premier
lancement démarre Java, puis l'écran affiche les micro-lots et les résultats
au fur et à mesure de l'exécution. Arrêter le serveur avec Ctrl+C.

Sous Linux ou macOS, remplacer les trois commandes par `python3 -m venv .venv`,
`.venv/bin/python -m pip install -r requirements.txt` et `.venv/bin/python app.py`.

## Notebook, collecte et exécution en ligne de commande

Dans les commandes ci-dessous, `python` désigne le Python de l'environnement virtuel.

| Action | Commande |
|---|---|
| Ouvrir le notebook | `python -m notebook Notebook_Controle_Big_Data.ipynb` |
| Rejouer le pipeline sans interface | `python pipeline.py` |
| Télécharger à nouveau le classeur depuis data.gov.ma | `python collecte.py --telecharger` |

Pour reproduire les chiffres du rapport, garder le classeur inclus. Le portail
peut publier une nouvelle version. Dans Jupyter, redémarrer le noyau et exécuter
toutes les cellules depuis le dossier qui contient aussi `pipeline.py`.

## Dossier

| Fichier | Contenu |
|---|---|
| `app.py`, `templates/` | Application et interface web locale |
| `collecte.py`, `data/` | Téléchargement et copie officielle ANRT sous ODbL |
| `pipeline.py` | Structured Streaming, Spark SQL et Spark MLlib |
| `Notebook_Controle_Big_Data.ipynb` | Démarche commentée et sorties de l'exécution |
| `resultats.json` | Résultats produits par la commande Spark |
| `Rapport_Controle_Big_Data.pdf` | Démarche, résultats, interprétation et limites |
| `Presentation_Controle_Big_Data.pptx` | Support de soutenance |
| `Demonstration_Controle_Big_Data.mp4` | Démonstration du traitement et de la restitution |

## Déroulé pour la soutenance

1. Ouvrir l'application et lancer le traitement devant le jury.
2. Lire les compteurs Structured Streaming au fil des micro-lots.
3. Expliquer les agrégations Spark SQL et ouvrir le tableau annuel.
4. Comparer la validation et le test, puis expliquer l'usage de la prévision T4-2026.
5. Conclure sur le petit effectif, la saisonnalité et les facteurs externes.

[Source ANRT · Parc de la téléphonie mobile](https://data.gov.ma/data/dataset/parc-de-la-telephonie-mobile-2006-2022)
