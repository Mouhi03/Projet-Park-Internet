"""Lance toute la chaîne d'un coup : collecte -> streaming -> machine learning.
Usage : python run_pipeline.py
"""
import subprocess, sys, time
from pathlib import Path

PY, ROOT = sys.executable, Path(__file__).parent


def run(*args, bg=False):
    cmd = [PY, *args]
    print(">>", " ".join(cmd))
    return subprocess.Popen(cmd, cwd=ROOT) if bg else subprocess.run(cmd, cwd=ROOT, check=True)


if __name__ == "__main__":
    run("src/collect_data.py")
    feeder = run("src/stream_feeder.py", "--reset", "--delai", "0.5", bg=True)
    time.sleep(1)
    run("src/streaming_ingest.py", "--reset", "--idle-timeout", "8")
    feeder.wait()
    run("src/train_model.py")
    print("\nTerminé. Lancez l'application :  python app/app.py  puis ouvrez http://localhost:5000")
