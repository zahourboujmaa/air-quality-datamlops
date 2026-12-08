import argparse
import os
import joblib
import mlflow
from sklearn.ensemble import RandomForestRegressor
from sklearn.linear_model import LinearRegression
from sklearn.metrics import mean_absolute_error

from prepare_dataset import build_dataset

VARIABLES = ["pm2_5", "pm10", "pm2_5_lag1", "pm10_lag1"]
CIBLE = "pm2_5_h1"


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


def main(csv_path):
    dataset = build_dataset(csv_path)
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

    # تسجيل النتائج والموديل الفائز في MLflow (متوافق مع جميع إصدارات السيرفر)
    mlflow_uri = os.getenv("MLFLOW_TRACKING_URI", "http://localhost:5000")
    mlflow.set_tracking_uri(mlflow_uri)
    mlflow.set_experiment("Air_Quality_Forecasting")

    meilleur_ml = min(modeles.keys(), key=lambda k: scores[k])
    model_file = "best_forecast_model.pkl"
    joblib.dump(modeles[meilleur_ml], model_file)

    with mlflow.start_run(run_name=f"Train_{meilleur_ml}"):
        mlflow.log_param("selected_method", selection)
        mlflow.log_param("registered_ml_model", meilleur_ml)
        mlflow.log_metric("mae_test", mae_test)
        mlflow.log_metric("mae_reference_persistance", mae_reference)
        for nom, score in scores.items():
            clean_name = nom.lower().replace(" ", "_")
            mlflow.log_metric(f"val_mae_{clean_name}", score)

        mlflow.log_artifact(model_file, artifact_path="model")
        print(f"\n✅ تم تسجيل الموديل ({meilleur_ml}) في MLflow بنجاح!")

    if os.path.exists(model_file):
        os.remove(model_file)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Evaluation des previsions de PM2.5 a H+1.")
    parser.add_argument("csv", nargs="?", default="historique_simule.csv")
    args = parser.parse_args()
    main(args.csv)