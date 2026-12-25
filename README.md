# Évolution du parc Internet au Maroc : pipeline Apache Spark

Projet du contrôle **Processus décisionnel Big Data** (5e année IA et Data, EMSI).

**Problématique** : comment le marché de l'Internet marocain évolue-t-il par opérateur et par technologie, et peut-on prévoir le parc d'abonnements des prochains trimestres pour aider à planifier les capacités et les investissements (fibre, mobile) ?

**Données** : portail data.gov.ma, producteur **ANRT**, jeu « Parc de l'Internet » (trimestriel, T1-2006 à T3-2026) :
https://data.gov.ma/data/dataset/parc-de-l-internet-2006-2022

## Architecture

```
data.gov.ma ──collect_data.py──> data/parc_normalise.csv (format long : trimestre x série)
                                        │  stream_feeder.py (1 CSV de 2 trimestres toutes les N s)
                                        ▼
                               data/stream_in/lot_0000.csv ...
                                        │  Spark Structured Streaming (readStream)
                                        ▼  + nettoyage Spark SQL dans foreachBatch
                               data/processed/clean (Parquet)
                     ┌──────────────────┴───────────────────┐
              Spark SQL (src/queries.py)            Spark MLlib (src/train_model.py)
                     │                                       │ models/prevision_parc + metrics.json
                     └──────────────► app/app.py (Flask + PySpark) ◄──┘  http://localhost:5000
```

## Étape 0 – Prérequis

| Outil | Version | Vérification |
|---|---|---|
| Python | **3.10 à 3.12 recommandé** (3.13/3.14 : PySpark peut ne pas être compatible) | `python --version` |
| Java (JDK) | **17** (obligatoire pour Spark) | `java -version` |

**Windows** : Spark natif Windows pose souvent des problèmes (`winutils`, `HADOOP_HOME`). Deux solutions :
1. **WSL2 (recommandé)** : `wsl --install` dans PowerShell administrateur, redémarrer, puis dans Ubuntu :
   `sudo apt update && sudo apt install -y openjdk-17-jdk python3-venv python3-pip`
2. Rester sous Windows avec Python 3.12 (`py -3.12 -m venv venv`) et JDK 17 installé. Si Spark échoue avec une erreur `winutils`/`HADOOP_HOME`, passer à WSL2.

**macOS** : `brew install openjdk@17`. **Linux** : `sudo apt install openjdk-17-jdk`.

## Étape 1 – Installer le projet

```bash
cd projet_parc_internet
python3 -m venv venv
source venv/bin/activate          # Windows : venv\Scripts\activate
pip install -r requirements.txt
```

## Étape 2 – Collecter les données depuis data.gov.ma

Le fichier `data/raw/parc_internet.xlsx` est déjà fourni (téléchargé depuis la fiche ci-dessus). Pour le transformer :

```bash
python src/collect_data.py
```

Le script lit la légende (lettre → libellé) et le tableau trimestre × séries, puis écrit `data/parc_normalise.csv` (une ligne par trimestre et par série : période, série, opérateur, technologie, catégorie, unité, valeur). Sortie attendue :
`[OK] 1494 lignes (1311 valeurs renseignées, 18 séries, 83 trimestres)`.

Options : `--telecharger` (télécharge la dernière version depuis le portail via l'API CKAN), `--fichier chemin.xlsx` (autre fichier). Si le fichier local est absent, il est téléchargé automatiquement.

## Étape 3 – Lancer le flux temps réel (2 terminaux)

Terminal 1 (le récepteur Spark) :
```bash
python src/streaming_ingest.py --reset
```
Terminal 2 (le simulateur d'arrivée des données) :
```bash
python src/stream_feeder.py --reset --delai 2
```
Dans le terminal 1 les micro-lots apparaissent :
```
[stream] lot 0: 36 lignes reçues, 16 conservées, 20 rejetées (cellules vides) | dernier trimestre : T2-2006
```
Le récepteur s'arrête seul après 20 s sans nouveau lot. Résultat : `data/processed/clean/` (Parquet) et `stream_status.json`. Au total : 42 lots, 1494 lignes reçues, 1311 conservées, 183 rejetées (séries pas encore commercialisées, donc cellules vides).

## Étape 4 – Entraîner le modèle Spark MLlib

```bash
python src/train_model.py
```
Affiche les résultats sur les 8 derniers trimestres (MAPE, MAE, RMSE) pour deux baselines et trois modèles, puis sauvegarde `models/prevision_parc/`, `metrics.json`, `backtest.json`. Résultat attendu : RandomForest retenu, MAPE d'environ 2,8 % contre 5,2 % pour la simple persistance.

## Étape 5 – Lancer l'application

```bash
python app/app.py
```
Ouvrez http://localhost:5000. Chaque graphique vient d'une requête Spark SQL, et la section « Prévoir » appelle le modèle MLlib. Arrêt : `Ctrl+C`.

## Raccourci : tout en une commande

```bash
python run_pipeline.py     # collecte + streaming + entraînement
python app/app.py
```

## Étape 6 – Le notebook

```bash
cd notebooks
jupyter notebook pipeline_parc_internet.ipynb
```
Exécutez les cellules dans l'ordre (après les étapes 2 à 4). Il contient la démarche, le code, les résultats et l'interprétation.

## Bonus Databricks

Le même code PySpark s'exécute sur Databricks avec ces adaptations :
1. Créez un compte gratuit (Databricks Free Edition) et un notebook Python.
2. Importez `parc_normalise.csv` (ou le fichier xlsx) dans un *Volume* Unity Catalog.
3. Remplacez `get_spark()` par la variable `spark` déjà fournie, et les chemins de `config.py` par des chemins de Volume.
4. Flux : un dossier du Volume joue le rôle de `stream_in` ; copiez-y les lots avec `dbutils.fs.cp` dans une boucle avec `time.sleep`, et `readStream.csv(<dossier>)` fonctionne de la même façon. Le `checkpointLocation` doit aussi pointer vers le Volume.
5. Pour la démonstration, affichez les résultats avec `display()`.

Cette partie n'a pas été testée : vérifiez les chemins sur votre espace.

## Dépannage

| Symptôme | Cause probable | Solution |
|---|---|---|
| `JAVA_HOME is not set` / `Unsupported class file` | Java absent ou trop ancien | Installer JDK 17 |
| `Python worker failed to connect` | Plusieurs Python installés | Activer le venv ; `get_spark()` force déjà l'interpréteur courant |
| Erreurs `winutils` / `HADOOP_HOME` (Windows) | Spark natif Windows | Utiliser WSL2 |
| `No module named openpyxl` | Dépendances non installées | `pip install -r requirements.txt` |
| Streaming ne lit rien | Lots déposés avant `--reset` ou ancien checkpoint | Relancer avec `--reset` pour les deux scripts |
| Page web sans graphiques | Données absentes ou pas d'Internet (Chart.js en CDN) | Faire les étapes 3 et 4 ; vérifier la connexion |
| `Address already in use` (port 5000) | Application déjà lancée | La fermer, ou changer `port=` dans `app/app.py` |

## Structure

```
config.py                 chemins, fiche data.gov.ma
run_pipeline.py           exécution enchaînée
src/collect_data.py       lecture du fichier Excel « large » + passage au format long
src/stream_feeder.py      simulateur de flux
src/streaming_ingest.py   Structured Streaming + nettoyage Spark SQL
src/queries.py            requêtes Spark SQL d'agrégation (fenêtres, CTE)
src/train_model.py        prévision MLlib (régression sur la croissance log)
app/app.py, templates/    application Flask + Spark
notebooks/                notebook commenté et exécuté
rapport/rapport.md        rapport (résultats de mon exécution ; à relire et compléter)
data/raw/parc_internet.xlsx   jeu de données ANRT (data.gov.ma)
```

## Scénario de démonstration (soutenance)

1. Présenter la problématique et la fiche data.gov.ma.
2. Terminal 1 : `streaming_ingest.py --reset` ; terminal 2 : `stream_feeder.py --reset` : montrer les lots qui arrivent.
3. `train_model.py` : commenter les métriques et les baselines.
4. `app/app.py` : parcourir le tableau de bord (fibre contre ADSL, parts de marché, saisonnalité), puis lancer une prévision.
5. Conclure sur l'aide à la décision et les limites.
