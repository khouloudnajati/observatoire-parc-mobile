
"""Application Flask avec backend Spark."""

import threading
import math

from flask import Flask, jsonify, render_template, request

from collecte import FICHE

from pipeline import (
    executer,
    session_spark,
    simuler_prevision
)

app = Flask(__name__)

lock = threading.Lock()

state = {
    "statut": "pret",
    "lots": [],
    "resultats": None,
    "erreur": None
}


# ==========================================
# EXECUTION DU PIPELINE SPARK
# ==========================================

def traiter():

    try:

        spark = session_spark()

        def progression(lot):

            with lock:
                state["lots"].append(lot)

        result = executer(
            spark,
            progression
        )

        with lock:

            state["resultats"] = result

            state["statut"] = "termine"

    except Exception as error:

        app.logger.exception(
            "Échec du traitement Spark"
        )

        with lock:

            state["statut"] = "erreur"

            state["erreur"] = str(error)


# ==========================================
# PAGE D'ACCUEIL
# ==========================================

@app.get("/")
def accueil():

    return render_template(
        "index.html",
        fiche=FICHE
    )


# ==========================================
# ETAT DU PIPELINE
# ==========================================

@app.get("/etat")
def etat():

    with lock:
        return jsonify(state)


# ==========================================
# LANCEMENT DU PIPELINE
# ==========================================

@app.post("/executer")
def lancer():

    with lock:

        if state["statut"] in (
            "en_cours",
            "simulation"
        ):

            return jsonify({
                "statut": state["statut"]
            }), 409

        state.update(
            statut="en_cours",
            lots=[],
            resultats=None,
            erreur=None
        )

    threading.Thread(
        target=traiter,
        daemon=True
    ).start()

    return jsonify({
        "statut": "en_cours"
    }), 202


# ==========================================
# SIMULATION DE PREVISION
# ==========================================

@app.post("/predict")
def predict():

    with lock:

        if state["statut"] != "termine":

            return jsonify({
                "erreur": (
                    "Veuillez terminer le pipeline Spark "
                    "avant de lancer une simulation."
                )
            }), 400

        state["statut"] = "simulation"

        trimestre = state["resultats"]["trimestre_prevu"]

    try:

        data = request.get_json()

        if not isinstance(data, dict):
            raise ValueError("Données invalides.")

        # Conversion des millions en milliers

        total = float(data["total"]) * 1000

        precedent = float(data["precedent"]) * 1000

        saison = float(data["saison"]) * 1000

        # Validation des valeurs saisies

        if not all(
            math.isfinite(v) and v > 0
            for v in (total, precedent, saison)
        ):

            raise ValueError(
                "Toutes les valeurs doivent être positives et finies."
            )

        # Calcul avec Spark MLlib

        spark = session_spark()

        prediction = simuler_prevision(
            spark,
            total,
            precedent,
            saison
        )

        if not math.isfinite(prediction) or prediction < 0:

            raise ValueError(
                "Prévision non valide pour ces valeurs."
            )

        variation = (
            (prediction - total) / total
        ) * 100

        return jsonify({

            "prediction": round(
                prediction / 1000, 3
            ),

            "variation": round(
                variation, 2
            ),

            "trimestre": trimestre,

            "modele": "Régression linéaire Spark MLlib"

        })

    except Exception as error:

        return jsonify({
            "erreur": str(error)
        }), 400

    finally:

        with lock:

            state["statut"] = "termine"


# ==========================================
# LANCEMENT DE L'APPLICATION
# ==========================================

if __name__ == "__main__":

    app.run(
        host="127.0.0.1",
        port=8050,
        use_reloader=False
    )
