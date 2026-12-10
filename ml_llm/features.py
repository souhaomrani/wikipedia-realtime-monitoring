"""Caractéristiques d'une modification Wikipédia.

Fichier partagé avec la partie Spark (personne 2) : l'entraînement et le
streaming doivent calculer exactement les mêmes valeurs.
"""
import re

FEATURES = [
    "size_delta",      # octets ajoutés (positif) ou retirés (négatif)
    "size_ratio",      # variation rapportée à la taille d'avant
    "is_anon",         # auteur non inscrit (adresse IP ou compte temporaire)
    "is_bot",
    "is_minor",
    "comment_length",  # longueur du résumé de modification
]


def extract_features(event):
    """event : message du topic `edits` (voir docs/message_format.md)."""
    old = event.get("length_old") or 0
    new = event.get("length_new") or 0
    # Le résumé commence souvent par /* Section */, ajouté automatiquement.
    comment = re.sub(r"/\*.*?\*/", "", event.get("comment") or "").strip()
    return {
        "size_delta": float(new - old),
        "size_ratio": float((new - old) / (old + 1)),
        "is_anon": float(bool(event.get("is_anonymous"))),
        "is_bot": float(bool(event.get("is_bot"))),
        "is_minor": float(bool(event.get("is_minor"))),
        "comment_length": float(len(comment)),
    }
