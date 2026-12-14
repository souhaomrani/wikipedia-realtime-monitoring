"""Récupère le texte ajouté et retiré entre deux versions d'une page."""
from html.parser import HTMLParser

import requests

HEADERS = {"User-Agent": "projet-etudiant-anomalies-wiki/1.0"}


class _DiffParser(HTMLParser):
    """Lit le tableau HTML renvoyé par l'API `compare`."""

    def __init__(self):
        super().__init__()
        self.added, self.removed = [], []
        self._target = None
        self._text = ""

    def handle_starttag(self, tag, attrs):
        if tag == "td":
            classes = (dict(attrs).get("class") or "").split()
            if "diff-addedline" in classes:
                self._target = self.added
            elif "diff-deletedline" in classes:
                self._target = self.removed

    def handle_data(self, data):
        if self._target is not None:
            self._text += data

    def handle_endtag(self, tag):
        if tag == "td" and self._target is not None:
            if self._text.strip():
                self._target.append(self._text.strip())
            self._target, self._text = None, ""


def parse_diff(html):
    parser = _DiffParser()
    parser.feed(html)
    return {"added": parser.added, "removed": parser.removed}


def fetch_diff(server, old_rev, new_rev):
    r = requests.get(
        f"https://{server}/w/api.php",
        params={"action": "compare", "format": "json",
                "fromrev": old_rev, "torev": new_rev, "prop": "diff"},
        headers=HEADERS, timeout=30)
    r.raise_for_status()
    body = r.json()
    if "error" in body:  # révision supprimée ou masquée
        raise LookupError(body["error"].get("info", "diff indisponible"))
    return parse_diff(body["compare"]["*"])
