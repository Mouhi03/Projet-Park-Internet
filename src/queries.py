"""Requêtes Spark SQL d'agrégation (utilisées par le notebook ET par l'application).

Les séries sont repérées par leur sens (opérateur, technologie, catégorie), pas par leur lettre
de colonne Excel, pour rester valables si le fichier évolue.
"""
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import config

VUE = "parc"

QUERIES = {
    "kpis": """
        WITH m AS (SELECT MAX(idx_trim) AS dernier FROM parc)
        SELECT
          MAX(CASE WHEN idx_trim = dernier THEN periode END)                                          AS periode,
          MAX(CASE WHEN operateur='Tous' AND technologie='Total' AND idx_trim = dernier     THEN valeur END) AS parc_global,
          MAX(CASE WHEN operateur='Tous' AND technologie='Total' AND idx_trim = dernier - 4 THEN valeur END) AS parc_global_an_1,
          MAX(CASE WHEN operateur='Tous' AND technologie='Mobile' AND idx_trim = dernier    THEN valeur END) AS mobile,
          MAX(CASE WHEN operateur='Tous' AND technologie='ADSL' AND idx_trim = dernier      THEN valeur END) AS adsl,
          MAX(CASE WHEN technologie='FTTH' AND idx_trim = dernier                           THEN valeur END) AS ftth,
          MAX(CASE WHEN technologie='FTTH' AND idx_trim = dernier - 4                       THEN valeur END) AS ftth_an_1,
          MAX(CASE WHEN technologie='Pénétration' AND idx_trim = dernier                    THEN valeur END) AS penetration,
          COUNT(*) AS lignes, COUNT(DISTINCT periode) AS trimestres, COUNT(DISTINCT serie) AS series
        FROM parc CROSS JOIN m""",
    "evolution_technologies": """
        SELECT periode, idx_trim, technologie, valeur FROM parc
        WHERE operateur = 'Tous' AND technologie IN ('Total', 'Mobile', 'ADSL', 'FTTH')
        ORDER BY idx_trim, technologie""",
    "parts_marche_evolution": """
        SELECT periode, idx_trim, operateur, valeur,
               ROUND(100 * valeur / SUM(valeur) OVER (PARTITION BY idx_trim), 2) AS part_pct
        FROM parc WHERE technologie = 'Total' AND operateur <> 'Tous'
        ORDER BY idx_trim, operateur""",
    "parts_marche_actuelles": """
        WITH t AS (SELECT periode, idx_trim, operateur, valeur,
                          100 * valeur / SUM(valeur) OVER (PARTITION BY idx_trim) AS part_pct
                   FROM parc WHERE technologie = 'Total' AND operateur <> 'Tous')
        SELECT periode, operateur, valeur, ROUND(part_pct, 1) AS part_pct
        FROM t WHERE idx_trim = (SELECT MAX(idx_trim) FROM t) ORDER BY valeur DESC""",
    "croissance_annuelle": """
        WITH t AS (SELECT serie, libelle, periode, idx_trim, valeur,
                          LAG(valeur, 4) OVER (PARTITION BY serie ORDER BY idx_trim) AS v_an_1,
                          LAG(valeur, 1) OVER (PARTITION BY serie ORDER BY idx_trim) AS v_prec
                   FROM parc WHERE unite = 'milliers')
        SELECT serie, libelle, periode, ROUND(valeur, 1) AS parc_milliers,
               ROUND(100 * (valeur / v_an_1 - 1), 1) AS croissance_annuelle_pct,
               ROUND(valeur - v_prec, 1) AS ajout_trimestre
        FROM t WHERE idx_trim = (SELECT MAX(idx_trim) FROM parc) AND v_an_1 >= 5
        ORDER BY parc_milliers DESC""",
    "penetration": """
        SELECT periode, idx_trim, valeur FROM parc WHERE technologie = 'Pénétration' ORDER BY idx_trim""",
    "records_ajouts": """
        WITH g AS (SELECT periode, idx_trim, valeur,
                          valeur - LAG(valeur) OVER (ORDER BY idx_trim) AS ajout
                   FROM parc WHERE operateur = 'Tous' AND technologie = 'Total')
        SELECT periode, ROUND(valeur, 0) AS parc_global, ROUND(ajout, 0) AS ajout_net
        FROM g WHERE ajout IS NOT NULL ORDER BY ajout DESC LIMIT 8""",
    "saisonnalite": """
        WITH g AS (SELECT trimestre, idx_trim, valeur - LAG(valeur) OVER (ORDER BY idx_trim) AS ajout
                   FROM parc WHERE operateur = 'Tous' AND technologie = 'Total')
        SELECT trimestre, ROUND(AVG(ajout), 0) AS ajout_moyen, COUNT(ajout) AS observations
        FROM g WHERE ajout IS NOT NULL AND idx_trim >= (SELECT MAX(idx_trim) - 20 FROM g)
        GROUP BY trimestre ORDER BY trimestre""",
    "series_disponibles": """
        SELECT serie, libelle, categorie, MIN(periode) AS depuis, COUNT(*) AS trimestres,
               MAX_BY(valeur, idx_trim) AS derniere_valeur
        FROM parc WHERE unite = 'milliers' GROUP BY serie, libelle, categorie ORDER BY serie""",
}


def charger_vue(spark):
    df = spark.read.parquet(str(config.CLEAN_PARQUET))
    df.createOrReplaceTempView(VUE)
    return df


def executer(spark, nom: str):
    """Exécute une requête nommée et renvoie une liste de dictionnaires (JSON-sérialisable)."""
    out = []
    for r in spark.sql(QUERIES[nom]).collect():
        d = r.asDict()
        out.append({k: (float(v) if hasattr(v, "as_tuple") else (str(v) if hasattr(v, "isoformat") else v))
                    for k, v in d.items()})
    return out
