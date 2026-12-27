"""Ajouter la route et activer le mode champion uniquement sur demande."""
from pathlib import Path
import subprocess
import ast
import tempfile

api = Path("api/main.py")
flux = Path("spark/stream_kan14.py")
branche = subprocess.check_output(["git", "branch", "--show-current"], text=True).strip()
if branche != "feature/KAN-22-champion":
    raise SystemExit("Branche feature/KAN-22-champion requise")
if subprocess.run(["git", "diff", "--quiet", "HEAD", "--", str(api), str(flux)]).returncode:
    raise SystemExit("Modifications locales détectées. Fichiers préservés.")
a, f = api.read_text(), flux.read_text()
if "api_kan22" in a or "/predictions/h1" in a or "KAN22_ACTIF" in f:
    raise SystemExit("Route ou intégration déjà présente")
app = [n for n in ast.parse(a).body if isinstance(n, ast.Assign)
       and any(isinstance(c, ast.Name) and c.id == "app" for c in n.targets)
       and isinstance(n.value, ast.Call) and ast.unparse(n.value.func).endswith("FastAPI")]
if len(app) != 1:
    raise SystemExit("Déclaration FastAPI différente, fichiers préservés")
lignes = a.splitlines(keepends=True)
lignes.insert(app[0].end_lineno, '''
import os as configuration_kan22
if configuration_kan22.getenv("KAN22_ACTIF") == "1":
    from api_kan22 import routeur
    app.include_router(routeur)

''')
a = "".join(lignes)
def modifier(texte, ancien, nouveau):
    if texte.count(ancien) != 1:
        raise SystemExit("Structure inattendue du consommateur, fichiers préservés")
    return texte.replace(ancien, nouveau)

f = modifier(f, "    if chemin:", '''    if os.getenv("KAN22_ACTIF") == "1":
        from kan22 import consommation
        prediction = consommation
    elif chemin:''')
f = modifier(f, "            finished = now()", '''            if isinstance(forecast, dict):
                rec.update(forecast)
                forecast = forecast["predicted_pm25_h1"]
            finished = now()''')
compile(a, str(api), "exec")
compile(f, str(flux), "exec")
dossier = Path(tempfile.mkdtemp(prefix="kan22-"))
for p in (api, flux):
    (dossier / p.name).write_bytes(p.read_bytes())
print("Sauvegarde hors dépôt", dossier)
try:
    api.write_text(a)
    flux.write_text(f)
except BaseException:
    for p in (api, flux):
        p.write_bytes((dossier / p.name).read_bytes())
    raise
print("Intégration installée, désactivée par défaut.")
