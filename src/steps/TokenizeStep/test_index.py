import unittest
from pathlib import Path

from src.Artifact import Artifact
from src.Pipeline import Pipeline
from src.steps.MergeTokensStep.index import get_jmdict
from src.steps.TokenizeStep.index import (
    TOKENIZER_MODE,
    TokenizeStep,
    combine_tokens_jmdict,
    get_lemma_reading,
    get_tokenizer,
    sudachi_node_to_dict,
    tokenize,
    tokenize_raw_sentences,
)


class TokenizeStepTests(unittest.TestCase):
    def test_tokenize_collects_lemmas_and_a_segmented_sentence(self):
        words, sentences = tokenize(["彼はすでに家に帰っている。"], tag="fixture")

        self.assertEqual(list(words), ["すでに", "家", "帰る", "いる"])
        self.assertEqual(words["帰る"].frequency, 1)
        self.assertEqual(words["家"].tags, {"fixture"})
        self.assertEqual(sentences[0].text, "彼はすでに家に帰っている。")
        self.assertEqual(sentences[0].lemma_surfaces["帰る"], "帰っ")

    def test_complete_readings_for_source_lemmas(self):
        words, _ = tokenize(["たぶん、歴代ファイターでも１、２をあらそう強さだわ", "家に帰っている。"])

        self.assertEqual(words["あらそう"].reading, "あらそう")
        self.assertEqual(get_lemma_reading("争う"), "あらそう")
        self.assertEqual(words["帰る"].reading, "かえる")

    def test_recovers_genitive_noun_from_verb_stem_and_keeps_verb_control(self):
        noun_source = "世界の成り立ち、英雄、神獣…何も知らないことばかり。"
        verb_source = "その契約は問題なく成り立ち、今も続いている。"
        words, sentences = tokenize([noun_source, verb_source])

        self.assertIn("成り立ち", words)
        self.assertEqual(words["成り立ち"].reading, "なりたち")
        self.assertEqual(words["成り立ち"].pos[0], "名詞")
        component = sentences[0].lemma_components["成り立ち"][0]
        self.assertEqual(component.lemma, "成り立つ")
        self.assertEqual(component.reading, "なりたつ")
        self.assertEqual(component.pos[0], "動詞")

        dictionary = get_jmdict()
        entry = dictionary.select_definition_entry("成り立ち", words["成り立ち"].component_counts)
        self.assertIsNotNone(entry)
        self.assertTrue(any(
            any(tag.lower().startswith("noun") for tag in sense["pos"])
            and any("origin" in gloss for gloss in sense["gloss"])
            for sense in entry["senses"]
        ))

        self.assertIn("成り立つ", words)
        self.assertNotIn("成り立ち", sentences[1].lemma_surfaces)

    def test_ambiguous_uninflected_kanji_uses_source_reading(self):
        tokenizer = get_tokenizer()
        word = "正義"
        ordinary_context = "正義を貫こうとすれば周囲と衝突する。"
        name_context = "プレジデント今一度正義とはなにかをよく考えたまえ"

        def find_word(text):
            return next(node for node in tokenizer.tokenize(text, TOKENIZER_MODE)
                        if node.surface() == word)

        ordinary = sudachi_node_to_dict(find_word(ordinary_context))
        name = sudachi_node_to_dict(find_word(name_context))

        self.assertEqual(ordinary["reading"], "せいぎ")
        self.assertEqual(ordinary["pos"][1], "普通名詞")
        self.assertEqual(name["reading"], "まさよし")
        self.assertEqual(name["pos"][1], "固有名詞")

        candidates, _ = tokenize([ordinary_context])
        self.assertEqual(candidates[word].reading, "せいぎ")

    def test_step_accepts_sentences_grouped_by_source_file(self):
        artifact = Artifact(
            [(Path("fixture.txt"), ["彼はすでに家に帰っている."])],
        )

        result = Pipeline([TokenizeStep()]).run(artifact)

        self.assertIn("帰る", result.data)
        self.assertEqual(len(result.sentences), 1)

    def test_keeps_kana_only_candidates_from_suspended_examples(self):
        """Ambiguous kana remains available for recall-first mining."""
        words, _ = tokenize([
            "何をしようが豪快にプチ・ブレスを吐いて勝利となります。",
            "さあ、さいだんのマナの種子に聖剣をかかげてみなさい。",
        ])

        self.assertIn("しよう", words)
        self.assertIn("さいだん", words)
        self.assertNotIn("さい", words)

    def test_keeps_kana_only_auxiliary_from_suspended_example(self):
        """Grammar forms remain available for recall-first mining."""
        words, _ = tokenize(["お前の後についてくから適当にがんばってくれ。"])

        self.assertIn("てく", words)

    def test_keeps_lexical_kana_adverb_from_suspended_examples(self):
        """The gate must not discard useful kana-only lexical vocabulary."""
        words, _ = tokenize(["長年探し続けて、ようやく見つけることができたわい。"])

        self.assertIn("ようやく", words)

    def test_keeps_long_kana_nouns(self):
        """Kana-only source text can contain legitimate lexical nouns."""
        words, _ = tokenize(["楽しいおもいでができた。"])

        self.assertIn("おもいで", words)

    def test_merges_kana_verb_compound_and_keeps_particle_boundary(self):
        def merge(text):
            raw = tokenize_raw_sentences(
                [text], tag="fixture", source_path=Path("fixture.txt")
            )[0]
            return combine_tokens_jmdict(raw.tokens, get_jmdict())

        target = "ランディたちがにげおくれたからしんぱいしてたの。"
        merged = merge(target)
        compound = next(token for token in merged if token["lemma"] == "にげおくれる")
        self.assertEqual(compound["surface"], "にげおくれ")
        self.assertEqual(compound["analysis_rule"], "jmdict_verb_compound")
        self.assertEqual(
            [part.surface for part in compound["components"]], ["にげ", "おくれ"]
        )
        self.assertIn("しんぱい", [token["lemma"] for token in merged])
        self.assertNotIn("にげる", [token["lemma"] for token in merged])
        self.assertNotIn("おくれる", [token["lemma"] for token in merged])
        words, _ = tokenize([target])
        self.assertEqual(words["にげおくれる"].frequency, 1)

        separate_verbs = merge("ランディたちがにげて、おくれたからしんぱいしてたの。")
        lemmas = [token["lemma"] for token in separate_verbs]
        self.assertNotIn("にげおくれる", lemmas)
        self.assertIn("にげて", lemmas)
        self.assertIn("おくれる", lemmas)

        independent_suffix = merge("映画を見損ねた。")
        lemmas = [token["lemma"] for token in independent_suffix]
        self.assertIn("損ねる", lemmas)
        self.assertNotIn("見損ねる", lemmas)

    def test_repeated_dictionary_verb_compound_survives_frequency_floor(self):
        from src.steps.FilterFrequencyStep.index import filter_useful_words

        words, _ = tokenize([
            "私、大切な事を言いそびれたのかも、知れないわ…",
            "さっきはお礼を言いそびれちゃったけどエマのスカーフ取ってくれてありがと！",
        ], tag="StarOcean2")

        candidate = words["言いそびれる"]
        self.assertEqual(candidate.frequency, 2)
        self.assertEqual(candidate.jmdict_verb_compound_occurrences, 2)
        filtered = filter_useful_words(words, min_frequency=4, keep_percent=100)
        self.assertIn("言いそびれる", filtered)

        one_off, _ = tokenize(["言いそびれた。"], tag="fixture")
        one_off_filtered = filter_useful_words(one_off, min_frequency=4, keep_percent=100)
        self.assertNotIn("言いそびれる", one_off_filtered)


if __name__ == "__main__":
    unittest.main()
