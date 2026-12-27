"""Contrôle du jeu de test KAN-15 sans écriture en base."""
import csv
import sys
from collections import defaultdict
from datetime import datetime, timezone

import kan15
from kan16 import H, VARIABLES, entrainement, heure, inference


def verifier(lignes):
    fin = datetime(2026, 12, 8, tzinfo=timezone.utc)
    groupes = defaultdict(list)
    for ligne in lignes:
        groupes[ligne[0], heure(ligne[1])].append(ligne)
    if len(lignes) != 6048 or len(groupes) != 504 or any(len(g) != 12 for g in groupes.values()):
        raise ValueError("Couverture horaire inattendue")
    donnees = entrainement(lignes, fin)
    if donnees.groupby("sensor_id").size().to_dict() != {s: 166 for s, _, _ in kan15.SENSORS}:
        raise ValueError("Effectifs inattendus")
    for _, r in donnees.iterrows():
        s, t = r.sensor_id, r.timestamp
        x = inference(groupes[s, t-H] + groupes[s, t], s, t+H)
        if x is None or list(x.columns) != VARIABLES or x.iloc[0].tolist() != r[VARIABLES].tolist():
            raise ValueError(f"Écart entre entraînement et inférence pour {s} à {t}")
        cible = sum(float(v[2]) for v in groupes[s, t+H]) / 12
        if abs(cible-r.pm2_5_h1) > 1e-9:
            raise ValueError("Cible incorrecte")
    print("PASS KAN-16 | 498 exemples | 8 variables | 498/498 identiques")


if __name__ == "__main__":
    if sys.argv[1:] == ["--postgres"]:
        contenu = kan15.psql("air_quality_kan15_test", """
            BEGIN READ ONLY;
            COPY (SELECT sensor_id, timestamp, pm2_5, pm10
                  FROM public.air_quality_measurements ORDER BY sensor_id, timestamp)
            TO STDOUT WITH CSV;
            COMMIT;
        """)
        verifier(list(csv.reader(contenu.splitlines())))
    elif not sys.argv[1:]:
        verifier([(r[0], r[1], r[4], r[5]) for r in kan15.generate()])
    else:
        raise SystemExit("Utilisation : python check_kan16.py [--postgres]")
