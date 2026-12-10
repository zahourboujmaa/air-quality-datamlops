import os
import sys
from datetime import datetime, timezone
from pathlib import Path

from airflow import DAG
from airflow.models import BaseOperator
from airflow.models.param import Param


class ApproveForecastModelOperator(BaseOperator):
    def execute(self, context):
        import joblib
        import mlflow
        from mlflow.tracking import MlflowClient
        from sklearn.metrics import mean_absolute_error

        # Le DAG peut être chargé depuis un dossier Airflow différent.
        root = Path(os.getenv("AIR_QUALITY_PROJECT_ROOT", Path(__file__).resolve().parents[2]))
        sys.path.insert(0, str(root / "mlflow_app"))
        try:
            from train import CIBLE, VARIABLES, build_dataset, split_dataset
        finally:
            sys.path.pop(0)

        version = str(context["params"]["candidate_version"])
        name = os.getenv("MLFLOW_MODEL_NAME", "pm25-h1")
        mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "http://localhost:5000"))
        client = MlflowClient()
        candidate = client.get_model_version(name, version)

        active_version = client.get_registered_model(name).aliases.get("champion")
        active = (
            client.get_model_version(name, active_version)
            if active_version is not None
            else None
        )

        if active is not None and active.version == candidate.version:
            self.log.info("La version %s est déjà active.", version)
            return {"approved": False, "reason": "already_active", "version": version}

        _, validation, _ = split_dataset(build_dataset())
        expected = validation[CIBLE]
        features = validation[VARIABLES]

        def score(model_version):
            if model_version.status != "READY":
                raise ValueError(f"La version {model_version.version} du modèle n'est pas prête.")
            path = client.download_artifacts(
                model_version.run_id, "model/best_forecast_model.pkl"
            )
            return float(mean_absolute_error(expected, joblib.load(path).predict(features)))

        persistence_mae = float(mean_absolute_error(expected, validation["pm2_5"]))
        candidate_mae = score(candidate)
        active_mae = score(active) if active is not None else None
        approved = candidate_mae < persistence_mae and (
            active_mae is None or candidate_mae < active_mae
        )

        self.log.info(
            "MAE sur %s lignes de validation. Candidat %s, actif %s, persistance %s.",
            len(validation), candidate_mae, active_mae, persistence_mae,
        )
        if approved:
            client.set_registered_model_alias(name, "champion", version)
            self.log.info("Version %s activée dans le registre MLflow.", version)
        else:
            self.log.info("Version %s refusée par les seuils de validation.", version)

        return {
            "approved": approved,
            "version": version,
            "candidate_mae": candidate_mae,
            "active_mae": active_mae,
            "persistence_mae": persistence_mae,
        }


with DAG(
    dag_id="air_quality_model_approval",
    description="Validation et activation d'une version PM2.5 H+1 dans MLflow",
    schedule=None,
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    params={"candidate_version": Param(type="integer", minimum=1)},
    tags=["phase-3", "air-quality"],
) as dag:
    approve_model = ApproveForecastModelOperator(task_id="approve_model")
