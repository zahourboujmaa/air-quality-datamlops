"""Traduire uniquement les commentaires identifiés, puis signaler le reste."""
import ast
import io
from pathlib import Path
import tokenize
import unicodedata


def arabe(texte):
    return any("ARABIC" in unicodedata.name(c, "") for c in texte)


def traduire(source, chemin):
    lignes = source.splitlines(keepends=True)
    for jeton in tokenize.generate_tokens(io.StringIO(source).readline):
        if jeton.type != tokenize.COMMENT or not arabe(jeton.string):
            continue
        numero, colonne = jeton.start
        avant = lignes[numero-1][:colonne]
        texte = jeton.string
        nouveau = None
        if chemin == "producer/producer.py":
            for cle, ville in zip(("CAP_001", "CAP_002", "CAP_003"), ("Agadir", "Casablanca", "Rabat")):
                if cle in avant:
                    nouveau = ville
            if "10%" in texte and "is_spike" in "".join(lignes[numero:numero+2]):
                nouveau = "Simuler un pic de pollution avec une probabilité de 10 %."
        if chemin == "spark/consumer_etl.py":
            for debut, mot, contenu in (
                ("# 1.", "PostgreSQL", "1. Connexion à PostgreSQL"),
                ("# 2.", "H+1", "2. Préparation de la table et de la colonne de prévision à H+1"),
                ("# 3.", "MLflow", "3. Chargement du modèle de prévision à H+1 depuis MLflow"),
            ):
                if texte.startswith(debut) and mot in texte:
                    nouveau = contenu
        if nouveau:
            lignes[numero-1] = avant + "# " + nouveau + lignes[numero-1][jeton.end[1]:]
    resultat = "".join(lignes)
    if ast.dump(ast.parse(source)) != ast.dump(ast.parse(resultat)):
        raise ValueError("Modification du programme détectée")
    return resultat


if __name__ == "__main__":
    import subprocess
    for nom in ("producer/producer.py", "spark/consumer_etl.py"):
        fichier = Path(nom)
        if not fichier.exists():
            continue
        original = fichier.read_bytes()
        traduction = traduire(original.decode(), nom).encode()
        if traduction != original:
            fichier.write_bytes(traduction)
            print("Commentaires traduits et syntaxe vérifiée", nom)
    noms = subprocess.check_output(["git", "ls-files", "-z"]).decode().split("\0")
    for nom in noms:
        p = Path(nom)
        if p.suffix in {".py", ".sql", ".sh", ".js", ".ts", ".yaml", ".yml"} and p.is_file():
            for i, ligne in enumerate(p.read_text(errors="replace").splitlines(), 1):
                if arabe(ligne):
                    print(f"Traduction à compléter : {nom}, ligne {i}")
