"""Application web : backend Flask + Apache Spark (PySpark).

Chaque requête de l'interface déclenche un traitement Spark :
  - requêtes Spark SQL sur le Parquet produit par le streaming,
  - prévision avec le modèle Spark MLlib (PipelineModel) sauvegardé.

Lancement : python app/app.py   ->   http://localhost:5000
"""
import json, sys
from pathlib import Path
from flask import Flask, jsonify, render_template, request

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import config
from src import queries
from src.spark_utils import get_spark
from src.train_model import prevoir

app = Flask(__name__)
_etat = {"spark": None, "modele": None}


def spark():
    if _etat["spark"] is None:
        _etat["spark"] = get_spark("AppParcInternet")
    queries.charger_vue(_etat["spark"])     # vue « parc » toujours à jour avec le Parquet
    return _etat["spark"]


def donnees_pretes() -> bool:
    return config.CLEAN_PARQUET.exists() and any(config.CLEAN_PARQUET.glob("*.parquet"))


def lire_json(chemin, defaut=None):
    return json.loads(chemin.read_text(encoding="utf-8")) if chemin.exists() else defaut


@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/statut")
def statut():
    return jsonify({"donnees_pretes": donnees_pretes(), "modele_pret": config.MODEL_DIR.exists(),
                    "source": lire_json(config.SOURCE_JSON, {"type": "inconnue"}),
                    "streaming": lire_json(config.STREAM_STATUS, None)})


@app.route("/api/requete/<nom>")
def requete(nom):
    if nom not in queries.QUERIES:
        return jsonify({"erreur": "Requête inconnue"}), 404
    if not donnees_pretes():
        return jsonify({"erreur": "Aucune donnée : lancez d'abord l'ingestion streaming."}), 503
    return jsonify(queries.executer(spark(), nom))


@app.route("/api/modele")
def modele():
    return jsonify({"metrics": lire_json(config.METRICS_JSON), "backtest": lire_json(config.BACKTEST_JSON, [])})


@app.route("/api/previsions")
def previsions():
    if not config.MODEL_DIR.exists():
        return jsonify({"erreur": "Modèle absent : lancez python src/train_model.py"}), 503
    from pyspark.ml import PipelineModel
    sp = spark()                      # session Spark d'abord (nécessaire pour charger le modèle)
    if _etat["modele"] is None:
        _etat["modele"] = PipelineModel.load(str(config.MODEL_DIR))
    serie = request.args.get("serie", "Q")
    try:
        horizon = max(1, min(8, int(request.args.get("horizon", 4))))
        if not serie.isalnum():
            raise ValueError("Série invalide.")
        res = prevoir(sp, _etat["modele"], serie, horizon)
    except ValueError as e:
        return jsonify({"erreur": str(e)}), 400
    meta = lire_json(config.METRICS_JSON, {})
    if meta:
        res["modele"] = meta["meilleur"]
        res["mape_test"] = meta["resultats"][meta["meilleur"]]["mape"]
        res["mape_persistance"] = meta["resultats"]["Baseline persistance"]["mape"]
    return jsonify(res)


if __name__ == "__main__":
    app.run(host="127.0.0.1", port=5000, debug=False, use_reloader=False, threaded=True)
