"""Machine learning avec Spark MLlib : prévoir l'évolution trimestrielle du parc Internet.

Problème : à partir de l'historique d'une série (ADSL Maroc Telecom, mobile Inwi, FTTH...),
prédire le parc du trimestre suivant. On modélise le taux de croissance logarithmique
y = ln(parc_t / parc_{t-1}) avec les 4 croissances précédentes, leur moyenne, l'accélération
et le trimestre (saisonnalité). Le parc prévu vaut parc_{t-1} * exp(y_prévu).

Ce choix rend le modèle indépendant de l'échelle (une série à 300 000 abonnés et une série à
18 millions se comparent) et on peut l'appliquer à n'importe quelle série.

Validation temporelle : entraînement sur le passé, test sur les 8 derniers trimestres.
Comparaison de LinearRegression, RandomForest et GBT à deux baselines :
  - persistance : parc_t = parc_{t-1}
  - tendance    : parc_t = parc_{t-1} * exp(croissance du trimestre précédent)

Usage : python src/train_model.py
"""
import json, math, shutil, sys
from pathlib import Path
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import OneHotEncoder, VectorAssembler
from pyspark.ml.regression import GBTRegressor, LinearRegression, RandomForestRegressor
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import config
from src.spark_utils import get_spark

HORIZON_TEST = 8          # nombre de trimestres réservés au test
SEUIL_MILLIERS = 5.0      # séries < 5 000 abonnés exclues (valeurs arrondies au millier : trop bruitées)
FEATURES = ["g1", "g2", "g3", "g4", "moy4", "accel", "trim_vec"]

SQL_LAGS = """
SELECT serie, libelle, periode, annee, trimestre, idx_trim, valeur,
       LAG(valeur, 1) OVER (PARTITION BY serie ORDER BY idx_trim) AS v1,
       LAG(valeur, 2) OVER (PARTITION BY serie ORDER BY idx_trim) AS v2,
       LAG(valeur, 3) OVER (PARTITION BY serie ORDER BY idx_trim) AS v3,
       LAG(valeur, 4) OVER (PARTITION BY serie ORDER BY idx_trim) AS v4,
       LAG(valeur, 5) OVER (PARTITION BY serie ORDER BY idx_trim) AS v5,
       LAG(idx_trim, 5) OVER (PARTITION BY serie ORDER BY idx_trim) AS i5
FROM parc WHERE unite = 'milliers' AND categorie = 'detail'
"""


def jeu_apprentissage(spark):
    """Construit le tableau (série, trimestre, variables retardées) avec Spark SQL."""
    base = spark.sql(SQL_LAGS)
    ok = (base.filter(F.col("i5") == F.col("idx_trim") - 5)           # 5 trimestres consécutifs
              .filter((F.col("valeur") > 0) & (F.col("v1") >= SEUIL_MILLIERS) & (F.col("v2") >= SEUIL_MILLIERS)
                      & (F.col("v3") >= SEUIL_MILLIERS) & (F.col("v4") >= SEUIL_MILLIERS)
                      & (F.col("v5") >= SEUIL_MILLIERS)))
    return (ok.withColumn("y", F.log(F.col("valeur") / F.col("v1")))
              .withColumn("g1", F.log(F.col("v1") / F.col("v2")))
              .withColumn("g2", F.log(F.col("v2") / F.col("v3")))
              .withColumn("g3", F.log(F.col("v3") / F.col("v4")))
              .withColumn("g4", F.log(F.col("v4") / F.col("v5")))
              .withColumn("moy4", (F.col("g1") + F.col("g2") + F.col("g3") + F.col("g4")) / 4)
              .withColumn("accel", F.col("g1") - F.col("g2"))
              .withColumn("trim_idx", (F.col("trimestre") - 1).cast("double")))


def etapes():
    ohe = OneHotEncoder(inputCols=["trim_idx"], outputCols=["trim_vec"], dropLast=False)
    asm = VectorAssembler(inputCols=FEATURES, outputCol="features")
    return [ohe, asm]


def metriques(df, col_pred):
    r = df.agg(F.sqrt(F.avg(F.pow(F.col(col_pred) - F.col("valeur"), 2))).alias("rmse"),
               F.avg(F.abs(F.col(col_pred) - F.col("valeur"))).alias("mae"),
               (100 * F.avg(F.abs(F.col(col_pred) - F.col("valeur")) / F.col("valeur"))).alias("mape")).first()
    return {"rmse": round(r["rmse"], 2), "mae": round(r["mae"], 2), "mape": round(r["mape"], 3)}


def libelle_periode(idx: int) -> str:
    annee = (idx - 1) // 4
    return f"T{idx - annee * 4}-{annee}"


def entrainer(spark):
    data = jeu_apprentissage(spark).cache()
    dernier = data.agg(F.max("idx_trim")).first()[0]
    seuil = dernier - HORIZON_TEST
    train, test = data.filter(F.col("idx_trim") <= seuil), data.filter(F.col("idx_trim") > seuil)
    n_train, n_test = train.count(), test.count()
    print(f"[ML] {data.select('serie').distinct().count()} séries, train={n_train} lignes "
          f"(jusqu'à {libelle_periode(seuil)}), test={n_test} lignes ({libelle_periode(seuil + 1)} à {libelle_periode(dernier)})")

    algos = {
        "LinearRegression": LinearRegression(featuresCol="features", labelCol="y", regParam=0.001, elasticNetParam=0.5),
        "RandomForest": RandomForestRegressor(featuresCol="features", labelCol="y", numTrees=200, maxDepth=5, seed=42),
        "GBT": GBTRegressor(featuresCol="features", labelCol="y", maxIter=60, maxDepth=3, stepSize=0.1, seed=42),
    }
    base = test.withColumn("pred_persistance", F.col("v1")).withColumn("pred_tendance", F.col("v1") * F.exp("g1"))
    resultats = {"Baseline persistance": metriques(base, "pred_persistance"),
                 "Baseline tendance": metriques(base, "pred_tendance")}
    modeles, predictions = {}, {}
    for nom, algo in algos.items():
        mod = Pipeline(stages=etapes() + [algo]).fit(train)
        pred = mod.transform(test).withColumn("pred_valeur", F.col("v1") * F.exp("prediction"))
        resultats[nom] = metriques(pred, "pred_valeur")
        modeles[nom], predictions[nom] = mod, pred
    for nom, m in resultats.items():
        print(f"[ML] {nom:<22} RMSE={m['rmse']:>9.2f}  MAE={m['mae']:>9.2f}  MAPE={m['mape']:>6.2f} %")

    meilleur = min(algos, key=lambda n: resultats[n]["mape"])
    print(f"[ML] Meilleur modèle (MAPE la plus basse) : {meilleur}")

    # Importance des variables
    noms = ["g1", "g2", "g3", "g4", "moy4", "accel", "T1", "T2", "T3", "T4"]
    dernier_etage = modeles[meilleur].stages[-1]
    vals = (list(dernier_etage.featureImportances.toArray()) if hasattr(dernier_etage, "featureImportances")
            else [abs(float(c)) for c in dernier_etage.coefficients])
    importances = sorted(({"variable": n, "importance": round(float(v), 4)} for n, v in zip(noms, vals)),
                         key=lambda x: -x["importance"])

    # Prévision de l'année test : réel vs modèle vs baselines (pour le graphique de l'application)
    bt = (predictions[meilleur].select("serie", "libelle", "periode", "idx_trim", "valeur", "pred_valeur", "v1", "g1")
          .withColumn("pred_persistance", F.col("v1")).orderBy("serie", "idx_trim").collect())
    backtest = [{"serie": r["serie"], "libelle": r["libelle"], "periode": r["periode"],
                 "reel": round(r["valeur"], 1), "prevu": round(r["pred_valeur"], 1),
                 "persistance": round(r["pred_persistance"], 1)} for r in bt]

    # Modèle final : on ré-entraîne l'algorithme retenu sur TOUTES les données disponibles
    final = Pipeline(stages=etapes() + [algos[meilleur]]).fit(data)
    shutil.rmtree(config.MODEL_DIR, ignore_errors=True)
    config.MODELS.mkdir(exist_ok=True)
    final.write().overwrite().save(str(config.MODEL_DIR))

    metrics = {"meilleur": meilleur, "periode_test": f"{libelle_periode(seuil + 1)} à {libelle_periode(dernier)}",
               "n_train": n_train, "n_test": n_test, "horizon_test": HORIZON_TEST,
               "seuil_milliers": SEUIL_MILLIERS, "resultats": resultats, "importances": importances}
    config.METRICS_JSON.write_text(json.dumps(metrics, ensure_ascii=False, indent=1), encoding="utf-8")
    config.BACKTEST_JSON.write_text(json.dumps(backtest, ensure_ascii=False), encoding="utf-8")
    return metrics


def prevoir(spark, modele, serie: str, horizon: int = 4):
    """Prévision récursive d'une série sur `horizon` trimestres avec le modèle MLlib sauvegardé."""
    rows = (spark.sql(f"SELECT idx_trim, periode, valeur FROM parc WHERE serie = '{serie}' ORDER BY idx_trim")
            .collect())
    if len(rows) < 6:
        raise ValueError("Pas assez d'historique pour cette série (6 trimestres minimum).")
    idx = [r["idx_trim"] for r in rows]
    val = [r["valeur"] for r in rows]
    if min(val[-5:]) < SEUIL_MILLIERS:
        raise ValueError(f"Série trop petite (moins de {int(SEUIL_MILLIERS * 1000)} abonnés) : les valeurs sont "
                         "arrondies au millier, la prévision ne serait pas fiable.")
    historique = [{"periode": r["periode"], "valeur": round(r["valeur"], 1)} for r in rows[-16:]]
    previsions = []
    for _ in range(horizon):
        g = [math.log(val[-k] / val[-k - 1]) for k in range(1, 5)]
        suivant = idx[-1] + 1
        ligne = [(g[0], g[1], g[2], g[3], sum(g) / 4, g[0] - g[1], float((suivant - 1) % 4))]
        df = spark.createDataFrame(ligne, ["g1", "g2", "g3", "g4", "moy4", "accel", "trim_idx"])
        y = modele.transform(df).first()["prediction"]
        nouveau = val[-1] * math.exp(y)
        idx.append(suivant)
        val.append(nouveau)
        previsions.append({"periode": libelle_periode(suivant), "valeur": round(nouveau, 1),
                           "croissance_pct": round(100 * (math.exp(y) - 1), 2)})
    return {"historique": historique, "previsions": previsions}


def main():
    spark = get_spark("MLParcInternet")
    spark.read.parquet(str(config.CLEAN_PARQUET)).createOrReplaceTempView("parc")
    entrainer(spark)
    print(f"[ML] sauvegardé : {config.MODEL_DIR}, {config.METRICS_JSON.name}, {config.BACKTEST_JSON.name}")
    spark.stop()


if __name__ == "__main__":
    main()
