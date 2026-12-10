"""Télécharge des modifications passées pour entraîner et évaluer le modèle.

On prend des modifications vieilles de quelques jours : Wikipédia a eu le temps
d'étiqueter `mw-reverted` celles qui ont été annulées.
"""
import argparse
import json
import sys
import time
from pathlib import Path
from datetime import datetime, timedelta, timezone

import requests

# même règle que le producteur (partie 1)
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "ingestion"))
from transform import is_anonymous  # noqa: E402

HEADERS = {"User-Agent": "projet-etudiant-anomalies-wiki/1.0"}


def to_event(change, server):
    """Convertit une réponse de l'API au format du topic `edits`."""
    user = change.get("user", "")
    old, new = change.get("oldlen", 0), change.get("newlen", 0)
    return {
        "event_time": change.get("timestamp"),
        "server_url": f"https://{server}",
        "title": change.get("title", ""),
        "namespace": change.get("ns", 0),
        "type": "edit",
        "user": user,
        "is_bot": "bot" in change,
        "is_anonymous": is_anonymous(user),
        "is_minor": "minor" in change,
        "length_old": old,
        "length_new": new,
        "length_delta": new - old,
        "rev_old": change.get("old_revid"),
        "rev_new": change.get("revid"),
        "comment": change.get("comment", "")[:500],
        "reverted": "mw-reverted" in change.get("tags", []),
    }


def collect(server, total, days_ago, output):
    # Plusieurs moments de la journée et plusieurs jours, pour varier les données.
    now = datetime.now(timezone.utc)
    slots = [now - timedelta(days=days_ago + i // 4, hours=6 * (i % 4)) for i in range(20)]
    per_slot = total // len(slots)
    count = 0
    with open(output, "w", encoding="utf-8") as out:
        for start in slots:
            params = {
                "action": "query", "format": "json", "list": "recentchanges",
                "rctype": "edit", "rcnamespace": 0,
                "rcprop": "title|ids|sizes|flags|user|comment|timestamp|tags",
                "rclimit": min(per_slot, 500),
                "rcstart": start.strftime("%Y-%m-%dT%H:%M:%SZ"),
            }
            for _ in range(3):
                r = requests.get(f"https://{server}/w/api.php", params=params,
                                 headers=HEADERS, timeout=30)
                if r.status_code != 429:
                    break
                # L'API demande de ralentir : on attend le délai qu'elle indique.
                time.sleep(int(r.headers.get("Retry-After", 60)))
            r.raise_for_status()
            for change in r.json()["query"]["recentchanges"]:
                out.write(json.dumps(to_event(change, server), ensure_ascii=False) + "\n")
                count += 1
            time.sleep(10)  # on reste poli avec l'API
    print(f"{count} modifications enregistrées dans {output}")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--server", default="fr.wikipedia.org")
    p.add_argument("--total", type=int, default=10000)
    p.add_argument("--days-ago", type=int, default=4)
    p.add_argument("--output", default="data/edits.jsonl")
    a = p.parse_args()
    import os
    os.makedirs(os.path.dirname(a.output) or ".", exist_ok=True)
    collect(a.server, a.total, a.days_ago, a.output)
