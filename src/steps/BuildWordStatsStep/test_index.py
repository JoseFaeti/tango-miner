import unittest
from pathlib import Path

from src.steps.BuildWordStatsStep.index import build_word_stats
from src.TokenizedSentence import TokenizedSentence


class BuildWordStatsTests(unittest.TestCase):
    def test_tracks_source_positions_and_surface_forms_only_for_merge_candidates(self):
        source = Path("source.txt")
        tokens = [
            {"surface": "途端", "lemma": "途端", "base_form": "途端",
             "reading": "トタン", "pos": ("名詞", "普通名詞", "一般", "*")},
            {"surface": "猫", "lemma": "猫", "base_form": "猫",
             "reading": "ネコ", "pos": ("名詞", "普通名詞", "一般", "*")},
            {"surface": "途端に", "lemma": "途端に", "base_form": "途端に",
             "reading": "トタンニ", "pos": ("名詞", "普通名詞", "一般", "*")},
        ]

        words, _ = build_word_stats([
            TokenizedSentence("途端 猫 途端に", "source", source, tokens),
        ])

        self.assertEqual(words["途端"].source_indexes, {source: 1 / 3})
        self.assertEqual(words["途端に"].source_indexes, {source: 1.0})
        self.assertEqual(words["途端"].surface_forms, {"途端"})
        self.assertEqual(words["途端に"].surface_forms, {"途端に"})
        self.assertIsNone(words["猫"].source_indexes)
        self.assertIsNone(words["猫"].surface_forms)


if __name__ == "__main__":
    unittest.main()
