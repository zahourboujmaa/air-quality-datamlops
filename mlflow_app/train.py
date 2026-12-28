import hashlib
import json
import sklearn
import os
from mlflow.models import infer_signature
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


def publication():
    """Explicit opt-in only. The simulator must never feed a live alias."""
    db = os.getenv("POSTGRES_DB", "").lower()
    name = os.getenv("KAN22_MODELE", "")
    uri = os.getenv("KAN22_URI", "")
    if os.getenv("KAN30_SOURCE") != "verified-real":
        return False
    if (not db or not name or not uri or os.getenv("KAN22_ALIAS", "champion") == "candidat"
            or any(tag in db + "/" + name.lower() for tag in ("simulation", "demo", "test", "kan15"))
            or os.getenv("KAN30_DEMO") == "1"):
        raise ValueError("Base, registre ou alias non admissible")
    return True


def main():
    publier = publication()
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

    uri = os.environ["KAN22_URI"] if publier else os.getenv("MLFLOW_TRACKING_URI", "http://localhost:5000")
    mlflow.set_tracking_uri(uri)
    mlflow.set_registry_uri(uri)
    mlflow.set_experiment("Air_Quality_Forecasting" if publier else "KAN16_Simulation")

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
            "variables": ",".join(VARIABLES),
            "target": CIBLE,
            "simulation": "false" if publier else "true",
            "selected_method": selection,
            "registered_ml_model": candidat,
            "dataset_source": f"postgresql:{os.getenv('POSTGRES_DB', 'air_quality_db')}/air_quality_measurements",
            "dataset_sha256": empreinte,
            "dataset_rows": len(dataset),
        })
        mlflow.log_metrics({
            "mae_test": mae_candidat_test,
            "mae_validation_candidate": scores[candidat],
            "mae_validation": scores[candidat],
            "mae_test_selected_method": mae_test,
            "mae_reference_persistance": mae_reference,
        })
        for nom, score in scores.items():
            clean_name = nom.lower().replace(" ", "_")
            mlflow.log_metric(f"val_mae_{clean_name}", score)

        modele = modeles[candidat]
        x = validation[VARIABLES]
        signature = infer_signature(x, modele.predict(x))
        mlflow.sklearn.log_model(modele, "model", signature=signature,
                                 pip_requirements=["scikit-learn==" + sklearn.__version__])

    result = dict(run_id=run.info.run_id, publication=False)
    if publier:
        from kan22 import Registre
        registre = Registre()
        version = mlflow.register_model(f"runs:/{run.info.run_id}/model", registre.nom)
        # Relire avec le même chargeur que FastAPI avant de publier l'alias.
        lu = registre.charger(version.version)
        if list(lu.feature_names_in_) != VARIABLES:
            raise ValueError("Schéma relu incompatible")
        registre.client.set_registered_model_alias(registre.nom, "candidat", version.version)
        result.update(publication=True, modele=registre.nom, version=version.version)
    return result


if __name__ == "__main__":
    print(json.dumps(main()))
