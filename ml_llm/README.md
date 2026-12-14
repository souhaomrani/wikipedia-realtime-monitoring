# Partie 3 : Machine Learning et LLM

Détecter les modifications inhabituelles de Wikipédia, puis les expliquer en français.

```
Wikimedia → Kafka → Spark (+ notre modèle) → topic alerts → explain.py → Ollama → MongoDB
```

## Fichiers

| Fichier | Rôle |
|---|---|
| `features.py` | Calcul des caractéristiques (partagé avec Spark) |
| `collect_data.py` | Téléchargement de modifications passées |
| `train.py` | Entraînement et évaluation de l'Isolation Forest |
| `wiki_diff.py` | Différences entre deux versions d'une page |
| `explain.py` | Topic `alerts` → Ollama → MongoDB |
| `test_partie3.py` | Tests |

## Utilisation

Depuis le dossier `ml_llm/` :

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

python collect_data.py        # environ 4 minutes
python train.py               # crée model/isolation_forest.joblib
python -m unittest test_partie3

ollama pull llama3.2:3b       # ou avec Docker : voir le README principal
python explain.py --file exemple_alerte.json   # essai sans Kafka ni MongoDB
python explain.py             # mode réel : Kafka + MongoDB
```

Réglages par variables d'environnement : `KAFKA_BOOTSTRAP`, `ALERTS_TOPIC`,
`MONGO_URI`, `MONGO_DB`, `OLLAMA_URL`, `OLLAMA_MODEL`.

## Le modèle

L'Isolation Forest isole les points par des coupures aléatoires : une
modification rare est isolée en peu de coupures, elle reçoit donc un score élevé.
Il est non supervisé.

Caractéristiques : variation de taille, variation relative, auteur anonyme, bot,
modification mineure, longueur du résumé.

### Évaluation

Données : 10 000 modifications de Wikipédia en français (70 % entraînement,
30 % test). Faute d'étiquettes, on considère comme suspectes les modifications
annulées ensuite (étiquette `mw-reverted`).

| Mesure | Résultat |
|---|---|
| ROC AUC | 0,71 (hasard : 0,50) |
| Part de modifications annulées | 2,0 % |
| Précision des alertes | 9,2 % |
| Rappel des alertes | 23,7 % |
| Part de modifications signalées | 5,1 % |

Une alerte a environ 4,7 fois plus de chances d'être une modification annulée
qu'une modification prise au hasard. En revanche, la plupart des alertes sont
légitimes : « inhabituel » ne veut pas dire « vandalisme ». C'est pourquoi le
LLM et un humain relisent ensuite.

Pistes d'amélioration : nombre de modifications par auteur sur une fenêtre de
temps, analyse du texte ajouté, comparaison avec un modèle supervisé.

## Interfaces avec le reste de l'équipe

### Pour Spark (personne 2)

```python
import joblib, pandas as pd
from features import FEATURES, extract_features

model = joblib.load("model/isolation_forest.joblib")
X = pd.DataFrame([extract_features(event)], columns=FEATURES)
is_alert = model.predict(X)[0] == -1
score = -model.decision_function(X)[0]
```

`event` est un message du topic `edits`. Utiliser la même version de
scikit-learn (`requirements.txt`). N'appliquer le modèle qu'aux événements
`type == "edit"`, `namespace == 0` et `wiki == "frwiki"` : il est entraîné sur
ceux-là.

### Message attendu sur le topic `alerts` (proposition à confirmer)

Tous les champs de la modification, plus `alert_id`,
`alert_type` (`isolation_forest`) et `score`. Voir `exemple_alerte.json`.
Les alertes sans `rev_old` / `rev_new` (pics d'activité) sont ignorées.

### Pour MongoDB et le dashboard (partie 4)

Base `wikipedia`, collection `explanations` :
`_id`, `alert_id`, `alert_type`, `title`, `url`, `score`, `diff`
(`added`, `removed`), `explanation`, `llm_model`, `created_at`.
Le nom de l'auteur n'est pas enregistré.

## Fiabilité

- Le message Kafka n'est validé qu'après l'écriture dans MongoDB : après une
  panne, il est relu.
- Rejouer un message ne crée pas de doublon (`_id` = wiki + numéro de révision).
- Le texte des pages est présenté au LLM comme une donnée, avec consigne de ne
  pas obéir à ce qu'il contient (limite les injections de prompt, sans les
  empêcher à coup sûr).
