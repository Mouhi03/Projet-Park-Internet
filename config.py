"""Configuration centrale du projet (chemins, jeu de données)."""
from pathlib import Path

ROOT = Path(__file__).resolve().parent
DATA_RAW = ROOT / "data" / "raw"
LOCAL_XLSX = DATA_RAW / "parc_internet.xlsx"          # fichier téléchargé depuis data.gov.ma
DATA_NORMALISE = ROOT / "data" / "parc_normalise.csv"  # format « long » produit par collect_data.py
STREAM_IN = ROOT / "data" / "stream_in"               # dossier surveillé par Structured Streaming
PROCESSED = ROOT / "data" / "processed"
CLEAN_PARQUET = PROCESSED / "clean"
CHECKPOINT = PROCESSED / "_checkpoint"
STREAM_STATUS = PROCESSED / "stream_status.json"
MODELS = ROOT / "models"
MODEL_DIR = MODELS / "prevision_parc"
METRICS_JSON = MODELS / "metrics.json"
BACKTEST_JSON = MODELS / "backtest.json"
SOURCE_JSON = ROOT / "data" / "source.json"

# --- Jeu de données : portail data.gov.ma, producteur ANRT, thème Internet / Télécom ---
PORTAIL = "https://data.gov.ma/data"
SLUG = "parc-de-l-internet-2006-2022"
FICHE_URL = f"{PORTAIL}/dataset/{SLUG}"

COLONNES = ["periode", "annee", "trimestre", "serie", "libelle", "operateur",
            "technologie", "categorie", "unite", "valeur"]
