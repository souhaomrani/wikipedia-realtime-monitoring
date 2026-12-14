import unittest

from explain import process_alert
from features import FEATURES, extract_features
from wiki_diff import parse_diff

ALERT = {"title": "Paris", "server_url": "https://fr.wikipedia.org", "user": "192.0.2.1",
         "is_anonymous": True, "comment": "/* Histoire */ ", "length_old": 99,
         "length_new": 49, "length_delta": -50, "rev_old": 1, "rev_new": 2, "score": 0.1}


class TestPartie3(unittest.TestCase):
    def test_features(self):
        f = extract_features(ALERT)
        self.assertEqual(list(f), FEATURES)
        self.assertEqual(f["size_delta"], -50)
        self.assertEqual(f["size_ratio"], -0.5)
        self.assertEqual(f["is_anon"], 1)
        self.assertEqual(f["comment_length"], 0)

    def test_features_champs_absents(self):
        self.assertEqual(set(extract_features({}).values()), {0.0})

    def test_parse_diff(self):
        html = ('<tr><td class="diff-deletedline diff-side-deleted"><div>ancien '
                '<del>texte</del></div></td><td class="diff-addedline">'
                '<div>nouveau &amp; texte</div></td></tr>')
        self.assertEqual(parse_diff(html),
                         {"added": ["nouveau & texte"], "removed": ["ancien texte"]})

    def test_alerte(self):
        doc = process_alert(ALERT, get_diff=lambda *a: {"added": ["xx"], "removed": []},
                            llm=lambda prompt: "Risque : moyen")
        self.assertEqual(doc["_id"], "fr.wikipedia.org:2")
        self.assertEqual(doc["explanation"], "Risque : moyen")
        self.assertNotIn("user", doc)

    def test_alerte_refusee(self):
        for champs in ({"rev_old": None}, {"server_url": "https://example.com"}):
            with self.assertRaises(ValueError):
                process_alert({**ALERT, **champs}, get_diff=self.fail, llm=self.fail)

    def test_diff_indisponible(self):
        def absent(*a):
            raise LookupError("révision masquée")
        doc = process_alert(ALERT, get_diff=absent, llm=self.fail)
        self.assertIsNone(doc["diff"])


if __name__ == "__main__":
    unittest.main()
