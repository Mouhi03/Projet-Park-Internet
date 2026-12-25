"""Ingestion en temps réel avec Spark Structured Streaming + prétraitement Spark SQL.

Le flux est simulé : stream_feeder.py dépose un CSV toutes les N secondes dans data/stream_in/.
Chaque micro-lot est nettoyé avec Spark SQL (unités harmonisées, dates, rejet des cellules vides)
puis ajouté au Parquet data/processed/clean.

Usage :
  python src/streaming_ingest.py --reset            # s'arrête après 20 s d'inactivité
  python src/streaming_ingest.py --idle-timeout 60
"""
import argparse, json, shutil, sys, time
from datetime import datetime
from pathlib import Path
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import config
from src.spark_utils import get_spark

SCHEMA = StructType([
    StructField("periode", StringType()), StructField("annee", IntegerType()),
    StructField("trimestre", IntegerType()), StructField("serie", StringType()),
    StructField("libelle", StringType()), StructField("operateur", StringType()),
    StructField("technologie", StringType()), StructField("categorie", StringType()),
    StructField("unite", StringType()), StructField("valeur", DoubleType()),
])

# Prétraitement Spark SQL appliqué à chaque micro-lot (vue temporaire « lot »)
SQL_NETTOYAGE = """
SELECT
    periode, annee, trimestre,
    annee * 4 + trimestre                                   AS idx_trim,
    last_day(make_date(annee, trimestre * 3, 1))            AS date_fin,
    serie,
    trim(libelle)                                           AS libelle,
    operateur, technologie, categorie,
    CASE WHEN unite = 'unites' THEN 'milliers'
         WHEN unite = 'ratio'  THEN 'pourcent' ELSE unite END AS unite,
    CASE WHEN unite = 'unites' THEN valeur / 1000.0
         WHEN unite = 'ratio'  THEN valeur * 100.0 ELSE valeur END AS valeur
FROM lot
WHERE valeur IS NOT NULL AND valeur >= 0
  AND serie IS NOT NULL
  AND annee BETWEEN 2000 AND 2100
  AND trimestre BETWEEN 1 AND 4
  AND unite IN ('milliers', 'unites', 'ratio')
"""


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--reset", action="store_true", help="repart de zéro (supprime Parquet + checkpoint)")
    ap.add_argument("--idle-timeout", type=int, default=20, help="arrêt après N s sans nouveau lot")
    a = ap.parse_args()

    if a.reset:
        for p in (config.CLEAN_PARQUET, config.CHECKPOINT):
            shutil.rmtree(p, ignore_errors=True)
        config.STREAM_STATUS.unlink(missing_ok=True)
    config.STREAM_IN.mkdir(parents=True, exist_ok=True)
    config.PROCESSED.mkdir(parents=True, exist_ok=True)

    spark = get_spark("StreamingParcInternet")
    etat = {"lots": 0, "lignes_brutes": 0, "lignes_propres": 0, "rejetees": 0,
            "derniere_periode": None, "dernier_lot": None, "actif": True}
    dernier_lot_ts = [time.time()]

    def traiter_lot(df, batch_id):
        brutes = df.count()
        if brutes == 0:
            return
        df.createOrReplaceTempView("lot")
        propre = df.sparkSession.sql(SQL_NETTOYAGE).dropDuplicates(["periode", "serie"])
        propre.write.mode("append").parquet(str(config.CLEAN_PARQUET))
        n = propre.count()
        derniere = propre.orderBy("idx_trim", ascending=False).select("periode").limit(1).collect()
        etat["lots"] += 1
        etat["lignes_brutes"] += brutes
        etat["lignes_propres"] += n
        etat["rejetees"] += brutes - n
        etat["derniere_periode"] = derniere[0][0] if derniere else etat["derniere_periode"]
        etat["dernier_lot"] = datetime.now().strftime("%H:%M:%S")
        config.STREAM_STATUS.write_text(json.dumps(etat, ensure_ascii=False), encoding="utf-8")
        dernier_lot_ts[0] = time.time()
        print(f"[stream] lot {batch_id}: {brutes} lignes reçues, {n} conservées, {brutes - n} rejetées "
              f"(cellules vides) | dernier trimestre : {etat['derniere_periode']}", flush=True)

    flux = (spark.readStream.schema(SCHEMA).option("header", "true")
            .option("maxFilesPerTrigger", 1)           # un fichier = un micro-lot
            .csv(str(config.STREAM_IN)))
    requete = (flux.writeStream.foreachBatch(traiter_lot)
               .option("checkpointLocation", str(config.CHECKPOINT))
               .trigger(processingTime="2 seconds").start())

    print(f"[stream] en écoute sur {config.STREAM_IN} (arrêt après {a.idle_timeout}s d'inactivité, Ctrl+C pour stopper)")
    try:
        while requete.isActive:
            requete.awaitTermination(2)
            if etat["lots"] > 0 and time.time() - dernier_lot_ts[0] > a.idle_timeout:
                break
    except KeyboardInterrupt:
        pass
    requete.stop()
    etat["actif"] = False
    config.STREAM_STATUS.write_text(json.dumps(etat, ensure_ascii=False), encoding="utf-8")
    print(f"[stream] terminé : {etat['lots']} lots, {etat['lignes_propres']} lignes propres, {etat['rejetees']} rejetées")
    spark.stop()


if __name__ == "__main__":
    main()
