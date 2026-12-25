# Rapport – Évolution du parc Internet au Maroc : pipeline Big Data avec Apache Spark

Contrôle Processus décisionnel Big Data – 5e année IA et Data – EMSI
Groupe : [noms] – Encadrants : Pr. Boubker Sbihi, Pr. Ghizlane Bouahouat

> Les chiffres ci-dessous viennent d'une exécution du pipeline sur le fichier fourni. Relancez le projet et vérifiez qu'ils correspondent avant de rendre ce rapport ; ajoutez les captures d'écran de l'application aux endroits indiqués.

## 1. Contexte et problématique
Le marché marocain de l'Internet a connu une croissance très forte depuis 2006, avec le passage de l'ADSL au mobile, puis à la fibre. Le régulateur (ANRT) et les trois opérateurs (Maroc Telecom, Orange, Inwi) doivent décider où investir et comment dimensionner leurs réseaux.

Problématique : **comment le parc Internet évolue-t-il par opérateur et par technologie, et peut-on prévoir le parc des prochains trimestres ?**

Intérêt décisionnel : repérer les technologies en croissance ou en recul, suivre les parts de marché, anticiper la saisonnalité des ajouts d'abonnements et fournir un ordre de grandeur du parc à venir pour la planification.

## 2. Données
- Source : portail data.gov.ma, producteur ANRT, jeu « Parc de l'Internet » : https://data.gov.ma/data/dataset/parc-de-l-internet-2006-2022
- Licence : ODbL. Format : XLSX, une feuille.
- Contenu : 83 trimestres (T1-2006 à T3-2026) et 18 séries (ADSL, mobile, FTTH, liaisons louées, autres offres, par opérateur et au total, taux de pénétration).
- Particularité : fichier « large » avec légende en en-tête. La fibre FTTH est donnée en unités, les autres séries en milliers.
- Après mise en forme : 1494 lignes (trimestre × série), dont 1311 valeurs renseignées (les séries apparaissent à des dates différentes, par exemple la fibre en T4-2015 et l'ADSL de Médi Telecom en 2018).
- Volume : le jeu est de petite taille (quelques centaines de Ko). Le pipeline est conçu comme du Big Data (Spark, flux, Parquet) mais n'en exploite pas l'échelle ; cette limite est assumée.

## 3. Architecture du pipeline
Collecte → mise en forme (format long) → simulateur de flux → Spark Structured Streaming → nettoyage Spark SQL → Parquet → Spark SQL (agrégations) et MLlib (prévision) → application Flask avec backend PySpark. Schéma dans le README.

## 4. Traitement en temps réel
Un script dépose un CSV de deux trimestres (36 lignes) toutes les 2 secondes dans un dossier surveillé (42 lots). `readStream` lit un fichier par micro-lot avec un schéma explicite ; chaque lot passe par `foreachBatch` où une requête Spark SQL le nettoie avant ajout au Parquet. Le flux est simulé, ce que l'énoncé autorise.
Bilan : 1494 lignes reçues, 1311 conservées, 183 rejetées (cellules vides).

## 5. Prétraitement avec Spark SQL
- Rejet des cellules vides ou négatives, contrôle de l'année et du trimestre.
- Harmonisation des unités : fibre divisée par 1000 (en milliers), taux de pénétration en pourcentage.
- Création de l'indice de trimestre et de la date de fin de trimestre ; dédoublonnage par (période, série).
- Agrégations : indicateurs du dernier trimestre (`CASE` + `CROSS JOIN`), parts de marché (`SUM() OVER (PARTITION BY ...)`), croissance annuelle (`LAG ... OVER`), ajouts nets et saisonnalité.

Résultats principaux (T3-2026) :
- Parc Internet total : 44,3 millions d'abonnements (+2,1 % sur un an), dont 41,3 millions en mobile. Taux de pénétration : 118,9 %.
- Parts de marché : Inwi 41,7 %, Maroc Telecom 30,6 %, Orange 27,8 %.
- Fixe : la fibre FTTH compte 1,65 million d'abonnés (+27 % sur un an) et dépasse l'ADSL (1,30 million, −12 % sur un an).
- Saisonnalité (5 dernières années) : le troisième trimestre ajoute en moyenne 2,7 millions d'abonnements, le quatrième en perd 1,4 million. Les huit plus gros ajouts trimestriels depuis 2006 tombent tous au troisième trimestre. La cause n'est pas dans les données ; une explication possible (à vérifier) est l'activité saisonnière de l'été.

[Insérer ici les captures : vue d'ensemble, opérateurs, saisonnalité.]

## 6. Machine learning avec Spark MLlib
**Problème.** Prévoir le parc d'une série au trimestre suivant.
**Modélisation.** Cible : `y = ln(parc_t / parc_(t-1))`. Variables : les quatre croissances précédentes, leur moyenne, l'accélération et le trimestre (encodage one-hot). Le parc prévu vaut `parc_(t-1) × exp(y)`. Ce choix rend le modèle indépendant de l'échelle et permet de l'appliquer à toute série. Dix séries détaillées (plus de 5 000 abonnés, 5 trimestres consécutifs) servent à l'apprentissage : 440 lignes d'entraînement et 80 de test.
**Validation temporelle.** Entraînement jusqu'à T3-2024, test de T4-2024 à T3-2026 (8 trimestres).

| Méthode | MAPE | MAE (milliers) | RMSE (milliers) |
|---|---|---|---|
| Baseline persistance | 5,18 % | 311 | 595 |
| Baseline tendance | 3,76 % | 449 | 988 |
| Régression linéaire | 3,52 % | 238 | 572 |
| **Random Forest (retenu)** | **2,82 %** | **205** | **427** |
| GBT | 3,79 % | 221 | 488 |

Le Random Forest est retenu (MAPE la plus basse) puis ré-entraîné sur toutes les données. Il réduit l'erreur de 45 % par rapport à la persistance. Les variables les plus importantes sont les croissances passées (g4, moyenne, g1) ; le trimestre pèse peu individuellement, la saisonnalité passant surtout par les croissances retardées.

Exemples de prévisions (récursives, en milliers) : parc total 43 629 en T4-2026 puis 46 677 en T3-2027 ; fibre 1 722 en T4-2026 puis 1 922 en T3-2027.

[Insérer ici les captures : qualité du modèle et prévision.]

## 7. Application
Application Flask dont chaque requête exécute un traitement Spark : tableau de bord (Spark SQL), qualité du modèle (résultats MLlib), prévision interactive (PipelineModel). Captures : [à insérer].

## 8. Interprétation et aide à la décision
- La croissance du parc ralentit (+2 % par an) : le marché approche de la saturation (pénétration supérieure à 100 %, car un abonné peut avoir plusieurs SIM). Les gains viennent surtout de la fibre.
- Les investissements de l'accès fixe doivent privilégier la fibre ; l'ADSL est en déclin continu.
- La forte saisonnalité (hausse au T3, baisse au T4) invite à adapter la capacité réseau et les campagnes commerciales au trimestre.
- Le modèle donne un ordre de grandeur utile à la planification : l'erreur moyenne est d'environ 3 % à un trimestre, et augmente avec l'horizon.

## 9. Limites
- Petit jeu de données (83 trimestres) : la prévision n'exploite pas l'échelle Big Data ; un seul découpage temporel, donc une mesure de l'erreur fragile.
- Pas de variables externes (prix, couverture, événements, population).
- Séries de moins de 5 000 abonnés exclues (valeurs arrondies au millier).
- La prévision récursive cumule les erreurs ; aucun intervalle de confiance n'est fourni.
- Le flux est simulé et Spark tourne en mode local.

## 10. Pistes d'amélioration
Ajouter des variables externes, tester des modèles de séries temporelles dédiés, calculer des intervalles de prévision, croiser avec d'autres jeux de l'ANRT (téléphonie mobile, fixe), déployer sur Databricks.

## 11. Conclusion
Le pipeline collecte le jeu ANRT, le traite en flux avec Spark Structured Streaming, le prépare avec Spark SQL, entraîne un modèle MLlib de prévision plus précis que les baselines et expose le tout dans une application. Il met en évidence le déclin de l'ADSL, l'essor de la fibre, la forte saisonnalité des ajouts et fournit des prévisions à court terme pour la décision.
