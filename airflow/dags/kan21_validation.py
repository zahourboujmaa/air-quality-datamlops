"""Décision H+1 sur 24 h de validation. Aucun droit d'écriture par défaut."""
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

if __name__ == "__main__":
    sys.path.insert(0, str(Path.cwd()))

import numpy as np
from kan16 import VARIABLES, CIBLE, entrainement


def signature_valide(signature):
    """Vérifier le contrat du fichier MLmodel avant toute désérialisation."""
    if not signature or not signature.inputs or not signature.outputs:
        return False
    entrees = signature.inputs.to_dict()
    if [c.get("name") for c in entrees] != VARIABLES:
        return False
    if any(c["type"] not in ("double", "float") for c in entrees[:6]):
        return False
    if any(c["type"] not in ("long", "integer", "double", "float") for c in entrees[6:]):
        return False
    sorties = signature.outputs.to_dict()
    if len(sorties) != 1:
        return False
    s = sorties[0]
    if s.get("name") not in (None, CIBLE):
        return False
    if s["type"] == "tensor":
        spec = s["tensor-spec"]
        return tuple(spec["shape"]) == (-1,) and spec["dtype"] in ("float32", "float64")
    return s["type"] in ("float", "double")


def charger(registre, run_id):
    """Comme KAN-22, lire model dans le run de la version. Contrôler la même copie."""
    from mlflow.models import Model
    with TemporaryDirectory() as dossier:
        chemin = registre.client.download_artifacts(run_id, "model", dossier)
        fiche = Model.load(chemin)
        if fiche.run_id != run_id or not signature_valide(fiche.signature):
            return None
        return registre.mlflow.sklearn.load_model(chemin)


def evaluer(registre, demande, appliquer=False):
    client, nom, alias = registre.client, registre.nom, registre.alias
    if alias == "candidat":
        raise ValueError("Les deux alias doivent être distincts")

    def alias_actuels():
        return dict(client.get_registered_model(nom).aliases)

    initial = alias_actuels()
    active = initial.get(alias)
    version = demande.get("version") or initial.get("candidat")
    bilan = dict(modele=nom, alias=alias, version_avant=active,
                 candidat=str(version) if version else None, cible=CIBLE, horizon_heures=1,
                 source="paramètre" if demande.get("version") else "alias candidat",
                 ecriture_autorisee=appliquer)

    def decision(motif):
        apres = alias_actuels().get(alias)
        if apres != (version if motif == "promu" else active):
            raise RuntimeError("État de l'alias différent de la décision attendue")
        return dict(bilan, version_active=apres, decision=motif)

    if not version:
        return decision("aucun candidat")
    version = str(version)
    if active == version:
        bilan["run_candidat"] = bilan["run_champion"] = client.get_model_version(nom, version).run_id
        return decision("déjà actif")
    fin = datetime.fromisoformat(demande["fin"])
    if fin.tzinfo is None or fin.minute or fin.second or fin.microsecond:
        raise ValueError("Fin de fenêtre attendue à l'heure pleine avec fuseau")
    fin = fin.astimezone(timezone.utc)
    debut = fin - timedelta(hours=24)
    fiches = {}
    for numero, role in [(version, "candidat"), (active, "champion")]:
        if numero is None:
            continue
        fiche = client.get_model_version(nom, numero)
        bilan[f"run_{role}"] = fiche.run_id
        if fiche.status != "READY":
            return decision("version non prête")
        run = client.get_run(fiche.run_id)
        if run.info.status != "FINISHED":
            return decision("run non terminé")
        params = run.data.params
        if ("simulation" in nom.lower() or params.get("simulation", "").lower() != "false"
                or "simulation" in run.data.tags.get("usage", "").lower()):
            return decision("simulation ou provenance non confirmée")
        if (params.get("horizon_hours") != "1" or params.get("target") != CIBLE
                or params.get("variables") != ",".join(VARIABLES)):
            return decision("contrat incompatible")
        # La MAE enregistrée atteste la validation amont. Seule la MAE recalculée
        # sur la fenêtre commune ci-dessous intervient dans le classement.
        methode = params.get("candidat")
        cle = f"mae_validation_{methode}" if methode else "mae_validation"
        mae = run.data.metrics.get(cle)
        if mae is None or not np.isfinite(mae) or mae < 0:
            return decision("métrique absente ou invalide")
        if not run.info.end_time or run.info.end_time >= debut.timestamp()*1000:
            return decision("attente de données postérieures au run")
        fiches[numero] = fiche.run_id
    cadre = entrainement(demande["lignes"], fin)
    cadre = cadre[(cadre.timestamp_h1 >= debut) & (cadre.timestamp_h1 < fin)]
    bilan.update(effectif=len(cadre), debut=debut.isoformat(), fin_exclue=fin.isoformat())
    if cadre.timestamp_h1.nunique() != 24:
        return decision("fenêtre de validation incomplète")
    x, y = cadre[VARIABLES], cadre[CIBLE].to_numpy()
    bilan["mae_persistance"] = float(np.mean(abs(x.pm2_5.to_numpy()-y)))
    for numero, cle in [(version, "mae_candidat"), (active, "mae_champion")]:
        if numero is None:
            continue
        modele = charger(registre, fiches[numero])
        if modele is None or list(getattr(modele, "feature_names_in_", [])) != VARIABLES:
            return decision("variables incompatibles")
        pred = np.asarray(modele.predict(x), dtype=float)
        if pred.shape != y.shape or not np.isfinite(pred).all():
            return decision("prédictions incompatibles")
        score = float(np.mean(abs(pred-y)))
        if not np.isfinite(score):
            return decision("métrique absente ou invalide")
        bilan[cle] = score
    if not bilan["mae_candidat"] < min(bilan["mae_persistance"], bilan.get("mae_champion", np.inf)):
        return decision("refusé")
    if not appliquer:
        return decision("admissible sans écriture")
    if alias_actuels() != initial or any(client.get_model_version(nom, n).run_id != r
                                         for n, r in fiches.items()):
        raise RuntimeError("Registre modifié pendant la validation")
    client.set_registered_model_alias(nom, alias, version)
    return decision("promu")


if __name__ == "__main__":
    from kan22 import Registre
    if not all(os.getenv(k) for k in ("KAN22_URI", "KAN22_MODELE", "KAN22_ALIAS")):
        raise ValueError("Configurer explicitement le registre et les alias")
    print(json.dumps(evaluer(Registre(), json.load(sys.stdin), os.getenv("KAN21_PROMOUVOIR") == "1"),
                     ensure_ascii=False, allow_nan=False))
