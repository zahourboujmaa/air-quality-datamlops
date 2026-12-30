"""Champion de simulation pour l'heure suivante. Aucun accès au registre de production."""
from math import isfinite
from pathlib import Path
import os

from kan16 import H, VARIABLES, heure, moyennes, variables

NAME = "pm25-h1-strict-simulation"
CONTRACT = "closed_hour_plus_two_v1"


def train():
    import pandas as pd
    from sklearn.ensemble import RandomForestRegressor
    from sklearn.metrics import mean_absolute_error
    from kan15 import generate, check, START

    rows = list(generate())
    check(rows)
    table = moyennes(((r[0], r[1], r[4], r[5]) for r in rows), START + 168*H)
    # t starts the last fully observed hour. At t+1h, forecast [t+2h, t+3h).
    data = []
    for sid, t in sorted(table, key=lambda k: (k[1], k[0])):
        x = variables(table, sid, t)
        if x and (sid, t+H) in table and (sid, t+2*H) in table:
            data.append([sid, t, t+H, t+2*H, *x, table[sid, t+2*H][0]])
    frame = pd.DataFrame(data, columns=["sensor_id", "source", "cutoff", "target", *VARIABLES, "observed"])
    # Non-overlapping raw hours, including lag, in each partition.
    def block(a, b):
        return frame[(frame.source-H >= heure(START)+a*H) & (frame.target < heure(START)+b*H)].copy()
    fit, val, test = block(0, 96), block(96, 132), block(132, 168)
    if tuple(map(len, (fit, val, test))) != (279, 99, 99):
        raise ValueError("Historique incomplet")
    model = RandomForestRegressor(n_estimators=100, random_state=42).fit(fit[VARIABLES], fit.observed)
    model.hour_contract_ = CONTRACT
    scores = {}
    for label, part in (("validation", val), ("test", test)):
        part["predicted"] = model.predict(part[VARIABLES])
        scores["mae_"+label] = float(mean_absolute_error(part.observed, part.predicted))
        scores["mae_"+label+"_persistance"] = float(mean_absolute_error(part.observed, part.pm2_5))
    if not all(map(isfinite, scores.values())) or scores["mae_validation"] >= scores["mae_validation_persistance"]:
        raise ValueError("Candidat non admissible sur la validation")
    return model, scores, test


def publish(folder):
    import mlflow.sklearn
    from mlflow.models import infer_signature
    from kan22 import Registre
    folder = Path(folder).resolve()
    uri = folder.as_uri()
    if os.environ.get("KAN22_URI") != uri or os.environ.get("KAN22_MODELE") != NAME or os.environ.get("KAN22_ALIAS") != "champion":
        raise ValueError("Registre local de simulation dédié requis")
    mlflow.set_tracking_uri(uri)
    mlflow.set_registry_uri(uri)
    mlflow.set_experiment("H1-strict-simulation")
    model, scores, test = train()
    with mlflow.start_run() as run:
        mlflow.log_params(dict(simulation=True, contract=CONTRACT, target="pm2_5", lead_from_cutoff_hours=1,
                               source_to_target_hours=2, variables=",".join(VARIABLES)))
        mlflow.log_metrics(scores)
        mlflow.sklearn.log_model(model, "model", signature=infer_signature(test[VARIABLES], test.predicted.to_numpy()),
                                 pip_requirements=["scikit-learn=="+__import__("sklearn").__version__])
    reg = Registre()
    v = mlflow.register_model(f"runs:/{run.info.run_id}/model", NAME)
    loaded = reg.charger(v.version)
    if loaded.hour_contract_ != CONTRACT or not (loaded.predict(test[VARIABLES]) == test.predicted).all():
        raise RuntimeError("Échec de relecture")
    reg.client.set_registered_model_alias(NAME, "champion", v.version)
    if reg.version() != str(v.version):
        raise RuntimeError("Alias divergent")
    return dict(model=NAME, alias="champion", version=str(v.version), run_id=run.info.run_id, **scores), test
