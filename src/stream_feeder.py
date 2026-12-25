"""Simule l'arrivée progressive des données : dépose un petit CSV toutes N secondes
dans data/stream_in/ (dossier surveillé par Structured Streaming), dans l'ordre chronologique."""
import argparse, shutil, sys, time
from pathlib import Path
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import config


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--lignes", type=int, default=36, help="lignes par micro-lot (36 = 2 trimestres)")
    ap.add_argument("--delai", type=float, default=2.0, help="secondes entre deux lots")
    ap.add_argument("--reset", action="store_true", help="vide le dossier avant de commencer")
    a = ap.parse_args()
    if not config.DATA_NORMALISE.exists():
        raise SystemExit("Fichier normalisé introuvable : lancez d'abord python src/collect_data.py")
    if a.reset and config.STREAM_IN.exists():
        shutil.rmtree(config.STREAM_IN)
    config.STREAM_IN.mkdir(parents=True, exist_ok=True)
    df = pd.read_csv(config.DATA_NORMALISE).sort_values(["annee", "trimestre", "serie"]).reset_index(drop=True)
    n = (len(df) + a.lignes - 1) // a.lignes
    for i in range(n):
        lot = df.iloc[i * a.lignes:(i + 1) * a.lignes]
        tmp = config.STREAM_IN / f".lot_{i:04d}.tmp"
        lot.to_csv(tmp, index=False, encoding="utf-8")
        tmp.rename(config.STREAM_IN / f"lot_{i:04d}.csv")      # écriture atomique
        print(f"[feeder] lot {i+1}/{n} : {lot.iloc[0]['periode']} -> {lot.iloc[-1]['periode']} ({len(lot)} lignes)", flush=True)
        time.sleep(a.delai)
    print("[feeder] terminé")


if __name__ == "__main__":
    main()
