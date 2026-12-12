
"""Structured Streaming, Spark SQL et régression Spark MLlib."""

import argparse
import json
import os
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StringType, StructField, StructType

from collecte import COLS, ROOT, lire_xlsx

RESULTATS = ROOT / "resultats.json"

FEATURES = ["total", "croissance", "base_saison"]

MODELE_SIMULATION = None

SCHEMA = StructType([
    StructField(name, StringType())
    for name in ["periode", *COLS.values()]
])


# ==========================================
# 1. INITIALISATION DE SPARK
# ==========================================

def session_spark():

    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

    spark = (
        SparkSession.builder
        .master(os.getenv("SPARK_MASTER", "local[2]"))
        .appName("Observatoire mobile ANRT")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    return spark


# ==========================================
# 2. NETTOYAGE DES DONNEES
# ==========================================

def nettoyer(spark, incoming):

    incoming.createOrReplaceTempView("brut")

    numeric = ", ".join(
        f"try_cast(replace(trim({name}), ',', '.') "
        f"AS DOUBLE) AS {name}"
        for name in COLS.values()
    )

    return spark.sql(f"""
        WITH types AS (
            SELECT
                upper(trim(periode)) AS periode,
                {numeric}
            FROM brut
        ),
        valides AS (
            SELECT *,
                cast(right(periode, 4) AS INT) AS annee,
                cast(substr(periode, 2, 1) AS INT) AS trimestre
            FROM types
            WHERE periode RLIKE '^T[1-4]-[0-9]{{4}}$'
                AND total > 0
                AND NOT isnan(total)
        )
        SELECT DISTINCT *,
            annee * 4 + trimestre - 1 AS indice
        FROM valides
    """)


# ==========================================
# 3. SPARK STRUCTURED STREAMING
# ==========================================

def streaming(spark, records, progression):

    lots = []

    if not records:
        raise ValueError("Aucune donnée à traiter.")

    with TemporaryDirectory() as work:

        folder = Path(work)
        inbox = folder / "entree"
        inbox.mkdir()

        data = (
            spark.readStream
            .schema(SCHEMA)
            .option("maxFilesPerTrigger", 1)
            .json(str(inbox))
        )

        query = (
            data.writeStream
            .format("memory")
            .queryName("reception_anrt")
            .option(
                "checkpointLocation",
                str(folder / "checkpoint")
            )
            .start()
        )

        try:

            dernier_batch_id = -1

            for start in range(0, len(records), 16):

                batch = records[start:start + 16]

                staging = folder / "lot.json"

                staging.write_text(
                    "\n".join(json.dumps(row) for row in batch),
                    encoding="utf-8"
                )

                staging.replace(
                    inbox / f"lot_{start:03d}.json"
                )

                query.processAllAvailable()

                event = next(
                    (
                        item
                        for item in reversed(query.recentProgress)
                        if item.get("numInputRows", 0) > 0
                        and item.get("batchId", -1) > dernier_batch_id
                    ),
                    None
                )

                if event is None:
                    raise RuntimeError(
                        "Aucun nouveau lot Spark détecté."
                    )

                dernier_batch_id = event["batchId"]

                clean = nettoyer(
                    spark,
                    spark.table("reception_anrt")
                )

                summary = clean.agg(
                    F.count("*").alias("valides"),
                    F.max("indice").alias("dernier_indice")
                ).first()

                indice = summary.dernier_indice

                entry = {
                    "lot": len(lots) + 1,
                    "lignes_lues": event.get("numInputRows", 0),
                    "cumul_valide": summary.valides,
                    "dernier_trimestre": (
                        f"T{indice % 4 + 1}-{indice // 4}"
                        if indice is not None
                        else "N/A"
                    )
                }

                lots.append(entry)

                progression(entry)

            clean = nettoyer(
                spark,
                spark.table("reception_anrt")
            ).cache()

            nombre_valides = clean.count()

            if nombre_valides == 0:

                clean.unpersist()

                raise ValueError(
                    "Aucune observation valide après nettoyage."
                )

        finally:
            query.stop()

    return clean, lots


# ==========================================
# 4. ANALYSE SPARK SQL ET MACHINE LEARNING
# ==========================================

def analyse(spark, observations, lots, n_raw):

    global MODELE_SIMULATION

    observations.createOrReplaceTempView("mobile")

    # Vérification des doublons

    doublons = spark.sql("""
        SELECT indice
        FROM mobile
        GROUP BY indice
        HAVING count(*) > 1
    """).take(1)

    if doublons:
        raise ValueError(
            "Plusieurs observations différentes "
            "pour un même trimestre."
        )

    # Agrégations annuelles

    annual = spark.sql("""
        SELECT
            annee,
            count(*) AS trimestres,
            round(avg(total), 1) AS parc_moyen,
            max_by(total, trimestre) AS dernier_parc
        FROM mobile
        GROUP BY annee
        ORDER BY annee
    """)

    # Historique trimestriel

    series = spark.sql("""
        SELECT
            periode,
            indice,
            total,
            pre,
            post,
            iam,
            medi,
            wana,
            round(100 * penetration, 2) AS penetration_pct
        FROM mobile
        ORDER BY indice
    """)

    # Construction des variables prédictives

    features = spark.sql("""
        SELECT
            c.periode,
            c.indice,
            c.total,
            c.total - p.total AS croissance,
            s.total AS base_saison,
            n.total AS label,
            n.periode AS cible
        FROM mobile c
        JOIN mobile p
            ON p.indice = c.indice - 1
        JOIN mobile s
            ON s.indice = c.indice - 3
        LEFT JOIN mobile n
            ON n.indice = c.indice + 1
    """)

    assembler = VectorAssembler(
        inputCols=FEATURES,
        outputCol="features"
    )

    assembled = assembler.transform(features)

    labelled = assembled.where(
        "label IS NOT NULL"
    ).cache()

    try:

        max_indice = labelled.agg(
            F.max("indice")
        ).first()[0]

        if max_indice is None:
            raise ValueError(
                "Données insuffisantes pour entraîner le modèle."
            )

        # Séparation chronologique train/test

        cutoff = max_indice - 7

        train = labelled.where(
            F.col("indice") < cutoff
        )

        test = labelled.where(
            F.col("indice") >= cutoff
        )

        n_train = train.count()
        n_test = test.count()

        if n_train == 0 or n_test == 0:
            raise ValueError(
                "Données insuffisantes pour la séparation train/test."
            )

        # Régression linéaire Spark MLlib

        regression = LinearRegression(
            regParam=0.05,
            maxIter=50
        )

        methods = {
            "regression": "prediction",
            "persistance": "total",
            "saisonnier": "base_saison"
        }

        # Validation chronologique

        validation = train.where(
            F.col("indice") >= cutoff - 8
        )

        selection_train = train.where(
            F.col("indice") < cutoff - 8
        )

        if (
            selection_train.count() == 0
            or validation.count() == 0
        ):
            raise ValueError(
                "Historique insuffisant pour la validation."
            )

        validator = (
            regression.fit(selection_train)
            .transform(validation)
            .cache()
        )

        try:

            validation_mae = {
                name: RegressionEvaluator(
                    labelCol="label",
                    predictionCol=column,
                    metricName="mae"
                ).evaluate(validator)
                for name, column in methods.items()
            }

        finally:
            validator.unpersist()

        # Sélection de la meilleure méthode

        winner = min(
            validation_mae,
            key=validation_mae.get
        )

        # Entraînement et évaluation

        model = regression.fit(train)

        predictions = model.transform(test).cache()

        try:

            metrics = {
                name: {
                    metric: RegressionEvaluator(
                        labelCol="label",
                        predictionCol=column,
                        metricName=metric
                    ).evaluate(predictions)
                    for metric in ("mae", "rmse")
                }
                for name, column in methods.items()
            }

            rows = [
                r.asDict()
                for r in predictions.select(
                    "cible",
                    "label",
                    "prediction",
                    "total",
                    "base_saison"
                ).collect()
            ]

            rows.sort(
                key=lambda r: (
                    int(r["cible"][-4:]),
                    int(r["cible"][1])
                )
            )

        finally:
            predictions.unpersist()

        # Modèle final utilisé par le simulateur

        MODELE_SIMULATION = regression.fit(labelled)

        # Dernière observation disponible

        latest = assembled.orderBy(
            F.desc("indice")
        ).first()

        # Prévision automatique du prochain trimestre

        if winner == "regression":

            forecast = MODELE_SIMULATION.transform(
                assembled.where(
                    F.col("indice") == latest.indice
                )
            ).first().prediction

        elif winner == "persistance":

            forecast = latest.total

        else:

            forecast = latest.base_saison

        next_index = latest.indice + 1

        # Analyse de la qualité des données

        quality = observations.agg(*[
            F.sum(
                F.col(name).isNull().cast("int")
            ).alias(name)
            for name in COLS.values()
        ]).first().asDict()

        # Résultats destinés à l'application

        return {

            "brut": n_raw,

            "valides": observations.count(),

            "manquants": quality,

            "lots": lots,

            "annuel": [
                r.asDict()
                for r in annual.collect()
            ],

            "serie": [
                r.asDict()
                for r in series.collect()
            ],

            "test": rows,

            "entrainement": n_train,

            "effectif_test": n_test,

            "metriques": metrics,

            "validation_mae": validation_mae,

            "meilleur": winner,

            "forecast": float(forecast),

            "trimestre_prevu": (
                f"T{next_index % 4 + 1}-{next_index // 4}"
            ),

            # Valeurs initiales du simulateur en millions

            "simulation": {

                "total": latest.total / 1000,

                "precedent": (
                    latest.total - latest.croissance
                ) / 1000,

                "saison": latest.base_saison / 1000

            }
        }

    finally:
        labelled.unpersist()


# ==========================================
# 5. EXECUTION DU PIPELINE COMPLET
# ==========================================

def executer(spark, progression=print):

    global MODELE_SIMULATION

    MODELE_SIMULATION = None

    records = lire_xlsx()

    clean, lots = streaming(
        spark,
        records,
        progression
    )

    try:

        return analyse(
            spark,
            clean,
            lots,
            len(records)
        )

    finally:
        clean.unpersist()


# ==========================================
# 6. SIMULATEUR INTERACTIF SPARK MLLIB
# ==========================================

def simuler_prevision(spark, total, precedent, saison):

    if MODELE_SIMULATION is None:

        raise ValueError(
            "Veuillez lancer le pipeline Spark avant la simulation."
        )

    data = spark.createDataFrame(
        [
            (
                float(total),
                float(total - precedent),
                float(saison)
            )
        ],
        ["total", "croissance", "base_saison"]
    )

    assembler = VectorAssembler(
        inputCols=FEATURES,
        outputCol="features"
    )

    prepared = assembler.transform(data)

    prediction = MODELE_SIMULATION.transform(
        prepared
    ).first().prediction

    return float(prediction)


# ==========================================
# 7. EXECUTION DIRECTE
# ==========================================

if __name__ == "__main__":

    parser = argparse.ArgumentParser(
        description=__doc__
    )

    parser.add_argument(
        "--sortie",
        type=Path,
        default=RESULTATS
    )

    args = parser.parse_args()

    spark = session_spark()

    try:

        result = executer(spark)

        args.sortie.write_text(
            json.dumps(
                result,
                indent=2,
                ensure_ascii=False
            ),
            encoding="utf-8"
        )

        print(
            f"Résultats enregistrés dans {args.sortie}"
        )

    finally:
        spark.stop()
