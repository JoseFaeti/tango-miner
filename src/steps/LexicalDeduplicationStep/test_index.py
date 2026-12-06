import unittest
from pathlib import Path

from src.SegmentedSentence import SegmentedSentence
from src.steps.LexicalDeduplicationStep.index import deduplicate_lexical_candidates
from src.TokenProvenance import TokenComponent
from tests.helpers import make_stats


class LexicalDeduplicationTests(unittest.TestCase):
    def test_overlapping_variant_matches_count_once_and_keep_long_surface(self):
        source = Path("source.txt")
        components = (TokenComponent("途端", "途端", "途端", "とたん", ("名詞",)),)
        base = make_stats(lemma="途端", reading="とたん", frequency=1, index_count=1)
        variant = make_stats(lemma="途端に", reading="とたんに", frequency=1, index_count=1)
        base.source_indexes = {source: 0.4}
        variant.source_indexes = {source: 0.2}
        base.component_counts = {components: 1}
        variant.component_counts = {components: 1}
        base.surface_forms = {"途端"}
        variant.surface_forms = {"途端に"}
        base.dictionary_entry_ids = {"100"}
        variant.dictionary_entry_ids = {"200"}
        sentence = SegmentedSentence(
            "ドアを開けた途端に、雨が降り出した。", "source", source,
            {"途端": "途端", "途端に": "途端に"},
            {"途端": (6, 8), "途端に": (6, 9)},
            {"途端": components, "途端に": components},
            {
                "途端": [("途端", (6, 8), components)],
                "途端に": [("途端に", (6, 9), components)],
            },
            0,
        )
        words = {"途端": base, "途端に": variant}

        self.assertEqual(deduplicate_lexical_candidates(words, [sentence]), 1)

        self.assertEqual(set(words), {"途端"})
        merged = words["途端"]
        self.assertEqual(merged.frequency, 1)
        self.assertEqual(merged.index_count, 1)
        self.assertEqual(merged.index, 0.2)
        self.assertEqual(merged.tags, {"source"})
        self.assertEqual(merged.surface_forms, {"途端", "途端に"})
        self.assertEqual(merged.dictionary_entry_ids, {"100", "200"})
        self.assertEqual(merged.lexical_variants, {"途端", "途端に"})
        self.assertEqual(merged.identity_aliases, {"途端に"})
        self.assertEqual(merged.variant_pos, {
            "途端": base.pos, "途端に": variant.pos,
        })
        self.assertEqual(merged.component_counts, {components: 1})
        self.assertEqual(sentence.lemma_surfaces, {"途端": "途端に"})
        self.assertEqual(sentence.lemma_occurrences["途端"], [("途端に", (6, 9), components)])

    def test_alias_only_candidate_uses_canonical_identity_and_keeps_each_source_once(self):
        first_source, second_source = Path("first.txt"), Path("second.txt")
        first = SegmentedSentence(
            "途端に雨が降った。", "first", first_source, {"途端に": "途端に"},
            {"途端に": (0, 3)}, {}, {"途端に": [("途端に", (0, 3), None)]}, 0,
        )
        second = SegmentedSentence(
            "その途端、雨が降った。", "second", second_source, {"途端": "途端"},
            {"途端": (2, 4)}, {}, {"途端": [("途端", (2, 4), None)]}, 1,
        )
        variant = make_stats(lemma="途端に", reading="とたんに", frequency=1, index_count=1)
        variant.source_indexes = {first_source: 0.3}
        variant.surface_forms = {"途端に"}
        base = make_stats(lemma="途端", reading="とたん", frequency=1, index_count=1)
        base.source_indexes = {second_source: 0.7}
        base.surface_forms = {"途端"}
        words = {"途端に": variant, "途端": base}

        deduplicate_lexical_candidates(words, [first, second])

        merged = words["途端"]
        self.assertEqual(merged.frequency, 2)
        self.assertEqual(merged.index_count, 2)
        self.assertEqual(merged.index, 0.5)
        self.assertEqual(merged.reading, "とたん")
        self.assertEqual(merged.surface_forms, {"途端", "途端に"})
        self.assertEqual(first.lemma_surfaces, {"途端": "途端に"})
        self.assertEqual(second.lemma_surfaces, {"途端": "途端"})

    def test_canonical_only_candidate_keeps_configured_alias_without_inventing_variant(self):
        canonical = make_stats(lemma="途端", reading="とたん", frequency=3, index_count=1)
        canonical.surface_forms = {"途端"}
        words = {"途端": canonical}

        self.assertEqual(deduplicate_lexical_candidates(words, []), 0)

        self.assertEqual(words, {"途端": canonical})
        self.assertEqual(canonical.frequency, 3)
        self.assertEqual(canonical.surface_forms, {"途端"})
        self.assertIsNone(canonical.lexical_variants)
        self.assertEqual(canonical.identity_aliases, {"途端に"})


if __name__ == "__main__":
    unittest.main()
