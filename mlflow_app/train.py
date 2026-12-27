import hashlib
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import joblib
import mlflow
from pandas.util import hash_pandas_object
from sklearn.ensemble import RandomForestRegressor
from sklearn.linear_model import LinearRegression
from sklearn.metrics import mean_absolute_error

if __package__:
    from .prepare_dataset import build_dataset
else:
    from prepare_dataset import build_dataset

from kan16 import VARIABLES, CIBLE


def split_dataset(dataset):
    heures = dataset["timestamp"].drop_duplicates().sort_values()
    if len(heures) < 10:
        raise ValueError("Il faut au moins 10 periodes exploitables pour le decoupage.")

    debut_validation = heures.iloc[int(len(heures) * 0.6)]
    debut_test = heures.iloc[int(len(heures) * 0.8)]

    train = dataset[dataset["timestamp_h1"] < debut_validation]
    validation = dataset[
        (dataset["timestamp"] >= debut_validation)
        & (dataset["timestamp_h1"] < debut_test)
    ]
    test = dataset[dataset["timestamp"] >= debut_test]
    return train, validation, test


def main():
    dataset = build_dataset()
    train, validation, test = split_dataset(dataset)

    modeles = {
        "Regression lineaire": LinearRegression(),
        "Random Forest": RandomForestRegressor(n_estimators=100, random_state=42),
    }

    scores = {
        "Persistance": mean_absolute_error(validation[CIBLE], validation["pm2_5"])
    }
    for nom, modele in modeles.items():
        modele.fit(train[VARIABLES], train[CIBLE])
        predictions = modele.predict(validation[VARIABLES])
        scores[nom] = mean_absolute_error(validation[CIBLE], predictions)

    selection = min(scores, key=scores.get)
    predictions_test = test["pm2_5"]
    if selection != "Persistance":
        predictions_test = modeles[selection].predict(test[VARIABLES])

    mae_test = mean_absolute_error(test[CIBLE], predictions_test)
    mae_reference = mean_absolute_error(test[CIBLE], test["pm2_5"])

    print(f"Lignes : entrainement={len(train)}, validation={len(validation)}, test={len(test)}")
    print(f"Lignes retirees aux frontieres : {len(dataset) - len(train) - len(validation) - len(test)}")
    print("\nMAE en validation :")
    for nom, score in scores.items():
        print(f"  {nom} : {score:.3f} ug/m3")

    print(f"\nMethode selectionnee en validation : {selection}")
    print(f"MAE de la methode selectionnee sur le test : {mae_test:.3f} ug/m3")
    print(f"MAE de la persistance sur le test : {mae_reference:.3f} ug/m3")

    mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "http://localhost:5000"))
    simulation = os.getenv("POSTGRES_DB") == "air_quality_kan15_test"
    mlflow.set_experiment("KAN16_Simulation" if simulation else "Air_Quality_Forecasting")

    candidat = min(modeles, key=scores.get)
    mae_candidat_test = mean_absolute_error(
        test[CIBLE], modeles[candidat].predict(test[VARIABLES])
    )
    empreinte = hashlib.sha256(
        hash_pandas_object(dataset, index=False).to_numpy().tobytes()
    ).hexdigest()

    with mlflow.start_run(run_name=f"Train_{candidat}") as run:
        mlflow.log_params({
            "horizon_hours": 1,
            "selected_method": selection,
            "registered_ml_model": candidat,
            "dataset_source": f"postgresql:{os.getenv('POSTGRES_DB', 'air_quality_db')}/air_quality_measurements",
            "dataset_sha256": empreinte,
            "dataset_rows": len(dataset),
        })
        mlflow.log_metrics({
            "mae_test": mae_candidat_test,
            "mae_validation_candidate": scores[candidat],
            "mae_test_selected_method": mae_test,
            "mae_reference_persistance": mae_reference,
        })
        for nom, score in scores.items():
            clean_name = nom.lower().replace(" ", "_")
            mlflow.log_metric(f"val_mae_{clean_name}", score)

        with TemporaryDirectory() as dossier:
            fichier = Path(dossier) / "best_forecast_model.pkl"
            joblib.dump(modeles[candidat], fichier)
            mlflow.log_artifact(str(fichier), artifact_path="model")

    if simulation:
        print("Simulation terminée sans inscription au registre.")
        return
    nom_registre = os.getenv("MLFLOW_MODEL_NAME", "pm25-h1")
    version = mlflow.register_model(
        f"runs:/{run.info.run_id}/model/best_forecast_model.pkl",
        nom_registre,
    )
    print(f"Modele enregistre : {version.name}, version {version.version}.")


if __name__ == "__main__":
    main()