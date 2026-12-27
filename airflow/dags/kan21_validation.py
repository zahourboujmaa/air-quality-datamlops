"""Valider sur les dernières heures closes, sans écrire dans le registre par défaut."""
import json
import os
from pathlib import Path
import sys
from datetime import datetime, timedelta

if __name__ == "__main__":
    sys.path.insert(0, str(Path.cwd()))

import numpy as np
from kan16 import VARIABLES, CIBLE, entrainement


def evaluer(registre, demande, appliquer=False):
    client, nom, alias = registre.client, registre.nom, registre.alias
    if alias == "candidat":
        raise ValueError("Les deux alias doivent être distincts")

    def alias_actuels():
        return client.get_registered_model(nom).aliases

    initial = alias_actuels()
    active = initial.get(alias)
    version = demande.get("version") or initial.get("candidat")
    bilan = dict(modele=nom, version_active=active, candidat=str(version) if version else None)

    def decision(motif):
        return dict(bilan, decision=motif)

    if not version:
        return decision("aucun candidat")
    version = str(version)
    if active == version:
        return decision("déjà actif")
    fin = datetime.fromisoformat(demande["fin"])
    debut = fin - timedelta(hours=24)
    fiches = {}
    for numero in [version] + ([active] if active else []):
        fiche = client.get_model_version(nom, numero)
        if fiche.status != "READY":
            return decision("version non prête")
        run = client.get_run(fiche.run_id)
        if run.info.status != "FINISHED":
            return decision("run non terminé")
        params = run.data.params
        if ("simulation" in nom.lower() or params.get("simulation", "").lower() != "false"
                or "simulation" in run.data.tags.get("usage", "").lower()):
            return decision("simulation ou provenance non confirmée")
        if params.get("horizon_hours") != "1" or params.get("variables") != ",".join(VARIABLES):
            return decision("contrat incompatible")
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
        modele = registre.charger(numero)
        if list(getattr(modele, "feature_names_in_", [])) != VARIABLES:
            return decision("variables incompatibles")
        pred = np.asarray(modele.predict(x), dtype=float)
        if pred.shape != y.shape or not np.isfinite(pred).all():
            return decision("prédictions incompatibles")
        bilan[cle] = float(np.mean(abs(pred-y)))
    if not bilan["mae_candidat"] < min(bilan["mae_persistance"], bilan.get("mae_champion", np.inf)):
        return decision("refusé")
    if not appliquer:
        return decision("admissible sans écriture")
    if alias_actuels() != initial or any(client.get_model_version(nom, n).run_id != r
                                         for n, r in fiches.items()):
        raise RuntimeError("Registre modifié pendant la validation")
    client.set_registered_model_alias(nom, alias, version)
    bilan["version_active"] = alias_actuels().get(alias)
    if bilan["version_active"] != version:
        raise RuntimeError("Écriture de l'alias non confirmée")
    return decision("promu")


if __name__ == "__main__":
    from kan22 import Registre
    if not all(os.getenv(k) for k in ("KAN22_URI", "KAN22_MODELE", "KAN22_ALIAS")):
        raise ValueError("Configurer explicitement le registre et les alias")
    print(json.dumps(evaluer(Registre(), json.load(sys.stdin), os.getenv("KAN21_PROMOUVOIR") == "1"),
                     ensure_ascii=False, allow_nan=False))
