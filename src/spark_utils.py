"""Création de la SparkSession (mode local, adaptée à un poste d'étudiant)."""
import os, sys
from pyspark.sql import SparkSession


def get_spark(app_name: str = "AccidentsMaroc", shuffle_partitions: int = 4) -> SparkSession:
    # Évite les erreurs « python worker » quand plusieurs Python sont installés
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    spark = (
        SparkSession.builder.master("local[*]")
        .appName(app_name)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark
