"""Installer une fois les ajouts KAN-25 dans la branche dédiée."""
from pathlib import Path
import subprocess
import tempfile


def installer():
    branche = subprocess.check_output(["git", "branch", "--show-current"], text=True).strip()
    if branche != "feature/KAN-25-demarrage-ci":
        raise SystemExit("Utiliser la branche feature/KAN-25-demarrage-ci")
    flux = Path("spark/stream_kan14.py")
    readme = Path("README.md")
    texte = flux.read_text()
    guide = readme.read_text() if readme.exists() else ""
    repere = '        sql = Path(__file__).with_name("kan14.sql").read_text()'
    bloc = '''        if not temporary:
            c.execute(Path(__file__).with_name("kan25_init.sql").read_text(encoding="utf-8"))
'''
    marque = "<!-- KAN25 -->"
    if bloc in texte and marque in guide:
        print("KAN-25 déjà installé")
        return
    if texte.count(repere) != 1 or "kan25_init.sql" in texte or marque in guide:
        raise SystemExit("Structure différente ou installation partielle. Aucun fichier modifié.")
    if subprocess.run(["git", "diff", "--quiet", "HEAD", "--", str(flux), str(readme)]).returncode:
        raise SystemExit("Changements locaux détectés dans le README ou le consommateur.")
    if not Path("spark/kan25_init.sql").is_file():
        raise SystemExit("Fichier SQL absent")
    cible = texte.replace(repere, bloc + repere)
    compile(cible, str(flux), "exec")
    annexe = """
<!-- KAN25 -->
## Démarrage et vérification KAN-25

Consulter [la procédure détaillée](KAN25.md). Sur une machine de test équipée de Docker,
utiliser un environnement Python dédié avec les dépendances du projet et
`python -m pip install -r requirements-kan22.txt`. Exécuter ensuite
`python verifier_kan25.py` pour vérifier Compose et le démarrage PostgreSQL isolé.
Le pipeline complémentaire est défini dans [Jenkinsfile.kan25](Jenkinsfile.kan25).
"""
    dossier = Path(tempfile.mkdtemp(prefix="kan25-"))
    for p in (flux, readme):
        if p.exists():
            (dossier/p.name).write_bytes(p.read_bytes())
    print("Sauvegarde hors dépôt", dossier)
    try:
        flux.write_text(cible)
        readme.write_text(guide.rstrip()+"\n"+annexe)
    except BaseException:
        for p in (flux, readme):
            copie = dossier/p.name
            if copie.exists():
                p.write_bytes(copie.read_bytes())
            else:
                p.unlink(missing_ok=True)
        raise
    print("Initialisation ajoutée au consommateur et au README")


if __name__ == "__main__":
    installer()
