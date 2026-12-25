"""Collecte du jeu « Parc de l'Internet » (ANRT) depuis data.gov.ma, puis mise en forme.

Le fichier Excel est « large » : une légende (lettre -> libellé) en haut, puis un tableau
trimestre x séries (colonnes A à R). Ce script le transforme en format « long » :
    periode, annee, trimestre, serie, libelle, operateur, technologie, categorie, unite, valeur

Fiche : https://data.gov.ma/data/dataset/parc-de-l-internet-2006-2022

Usage :
  python src/collect_data.py                    # utilise data/raw/parc_internet.xlsx, sinon le télécharge
  python src/collect_data.py --fichier chemin.xlsx
  python src/collect_data.py --telecharger      # force le téléchargement depuis le portail
"""
import argparse, json, re, sys
from pathlib import Path
import pandas as pd
import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import config


def telecharger() -> Path:
    """Interroge l'API CKAN du portail et télécharge la ressource XLSX la plus récente."""
    rep = requests.get(f"{config.PORTAIL}/api/3/action/package_show", params={"id": config.SLUG}, timeout=60)
    rep.raise_for_status()
    res = [r for r in rep.json()["result"]["resources"] if (r.get("format") or "").lower() in ("xlsx", "xls")]
    if not res:
        raise SystemExit("Aucune ressource XLSX sur la fiche. Téléchargez le fichier à la main (voir README).")
    res.sort(key=lambda r: r.get("last_modified") or r.get("created") or "")
    r0 = res[-1]
    config.DATA_RAW.mkdir(parents=True, exist_ok=True)
    contenu = requests.get(r0["url"], timeout=120)
    contenu.raise_for_status()
    config.LOCAL_XLSX.write_bytes(contenu.content)
    print(f"[OK] téléchargé : {r0['url']} ({len(contenu.content)/1024:.1f} Ko)")
    return config.LOCAL_XLSX


def nettoyer(txt) -> str:
    return re.sub(r"\s+", " ", str(txt).replace('"', "")).strip()


def decrire(libelle: str) -> dict:
    """Déduit opérateur, technologie, catégorie et unité à partir du libellé de la série."""
    l = libelle.lower()
    if "itissalat" in l:
        op = "Maroc Telecom"
    elif "medi telecom" in l:
        op = "Orange (Médi Telecom)"
    elif "wana" in l:
        op = "Inwi (Wana Corporate)"
    else:
        op = "Tous"
    if "pénétration" in l or "penetration" in l:
        techno = "Pénétration"
    elif "mobile" in l and "data only" in l:
        techno = "Mobile data seule"
    elif "mobile" in l and "voix" in l:
        techno = "Mobile voix + data"
    elif "mobile" in l:
        techno = "Mobile"
    elif "adsl" in l:
        techno = "ADSL"
    elif "ftth" in l:
        techno = "FTTH"
    elif "liaisons" in l:
        techno = "Liaisons louées"
    elif "autres offres" in l:
        techno = "Autres offres"
    else:
        techno = "Total"
    if techno == "Pénétration":
        cat = "indicateur"
    elif "global" in l or (techno == "Total" and op != "Tous"):
        cat = "agregat"
    else:
        cat = "detail"
    if "en milliers" in l:
        unite = "milliers"
    elif "taux" in l:
        unite = "ratio"
    else:
        unite = "unites"          # ex. FTTH : nombre d'abonnés, pas en milliers
    return {"operateur": op, "technologie": techno, "categorie": cat, "unite": unite}


def transformer(chemin: Path) -> pd.DataFrame:
    brut = pd.read_excel(chemin, header=None)
    col0 = brut.iloc[:, 0].astype(str).str.strip().str.lower()
    ligne_entete = col0[col0.str.startswith("période") | col0.str.startswith("periode")]
    if ligne_entete.empty:
        raise SystemExit("Ligne d'en-tête « Période (à fin) » introuvable : le fichier a changé de format.")
    ie = ligne_entete.index[0]
    legende = {}
    for i in range(ie):
        code, lib = brut.iat[i, 0], brut.iat[i, 1]
        if isinstance(code, str) and len(code.strip()) == 1 and pd.notna(lib):
            legende[code.strip()] = nettoyer(lib)
    codes = [str(c).strip() for c in brut.iloc[ie, 1:]]
    lignes = []
    for i in range(ie + 1, len(brut)):
        m = re.match(r"T([1-4])-(\d{4})", str(brut.iat[i, 0]).strip())
        if not m:
            continue
        trim, annee = int(m.group(1)), int(m.group(2))
        for j, code in enumerate(codes, start=1):
            if code not in legende:
                continue
            val = pd.to_numeric(brut.iat[i, j], errors="coerce")
            lignes.append({"periode": f"T{trim}-{annee}", "annee": annee, "trimestre": trim,
                           "serie": code, "libelle": legende[code], **decrire(legende[code]),
                           "valeur": val})
    df = pd.DataFrame(lignes)[config.COLONNES]
    return df


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--fichier", type=Path)
    ap.add_argument("--telecharger", action="store_true")
    a = ap.parse_args()
    if a.fichier:
        chemin = a.fichier
    elif config.LOCAL_XLSX.exists() and not a.telecharger:
        chemin = config.LOCAL_XLSX
        print(f"[info] fichier local utilisé : {chemin}")
    else:
        chemin = telecharger()
    df = transformer(chemin)
    config.DATA_NORMALISE.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(config.DATA_NORMALISE, index=False, encoding="utf-8")
    valides = int(df["valeur"].notna().sum())
    config.SOURCE_JSON.write_text(json.dumps({
        "type": "reel", "producteur": "ANRT", "fiche": config.FICHE_URL, "fichier": chemin.name,
        "lignes": len(df), "valeurs_renseignees": valides,
        "periode_min": df.iloc[0]["periode"], "periode_max": df.iloc[-1]["periode"],
        "series": int(df["serie"].nunique())}, ensure_ascii=False, indent=1), encoding="utf-8")
    print(f"[OK] {len(df)} lignes ({valides} valeurs renseignées, {df['serie'].nunique()} séries, "
          f"{df['periode'].nunique()} trimestres) -> {config.DATA_NORMALISE}")


if __name__ == "__main__":
    main()
