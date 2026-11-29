import unittest

from src.Artifact import Artifact
from src.Grammar import ExcludeGrammarTokensStep, GrammarStep
from src.grammar_rules.alignment import aligned_tokens
from src.grammar_rules.registry import RULES
from src.grammar_rules.rules.niamaeru.index import RULE, match_niamaeru
from src.grammar_rules.rules.te_iru.test_index import sentence, tok
from src.GrammarConstants import GRAMMAR_EXPRESSIONS, LEGACY_GRAMMAR_EXPRESSIONS


class NiAmaeruTests(unittest.TestCase):
    def test_analyzer_forms_and_controls(self):
        try:
            from sudachipy import dictionary, tokenizer

            analyzer = dictionary.Dictionary(
                config_path="sudachi.config.json", dict="full"
            ).create()
        except (ImportError, OSError, RuntimeError) as exc:
            self.skipTest(f"Sudachi full dictionary unavailable: {exc}")
        cases = {
            "団長さんが戻るまでお言葉に甘えさせてもらいましょう。": "に甘えさせ",
            "ご厚意に甘える。": "に甘える",
            "ご厚意に甘えた。": "に甘えた",
            "ご厚意に甘えてよい。": "に甘えて",
            "ご厚意に甘えませんでした。": "に甘えませんでした",
            "ご厚意に甘えれば。": "に甘えれば",
            "ご好意にあまえる。": "にあまえる",
            "ご厚意に甘えましょう。": "に甘えましょう",
            "ご厚意に甘えられます。": "に甘えられます",
            "ご厚意に甘えさせた。": "に甘えさせた",
            "甘えるだけ。": None,
            "ご厚意を甘える。": None,
            "ご厚意に、甘える。": None,
            "ご厚意に 甘える。": None,
            "ご厚意に甘やかす。": None,
        }
        for text, expected in cases.items():
            with self.subTest(text=text):
                raw = [
                    tok(m.surface(), m.dictionary_form(), m.part_of_speech())
                    for m in analyzer.tokenize(text, tokenizer.Tokenizer.SplitMode.C)
                ]
                tokens, error = aligned_tokens(text, raw)
                self.assertIsNone(error)
                matches = [text[start:end] for start, end in match_niamaeru(tokens)]
                self.assertEqual(matches, [] if expected is None else [expected])

    def test_reservation_example_and_identity(self):
        source_text = "団長さんが戻るまでお言葉に甘えさせてもらいましょう。"
        source = sentence(
            source_text,
            [
                tok("団長", "団長", ("名詞",)),
                tok("さん", "さん", ("接尾辞",)),
                tok("が", "が", ("助詞",)),
                tok("戻る", "戻る", ("動詞",)),
                tok("まで", "まで", ("助詞",)),
                tok("お", "お", ("接頭辞",)),
                tok("言葉", "言葉", ("名詞",)),
                tok("に", "に", ("助詞",)),
                tok("甘え", "甘える", ("動詞",)),
                tok("させ", "させる", ("助動詞",)),
                tok("て", "て", ("助詞",)),
                tok("もらい", "もらう", ("動詞",)),
                tok("ましょう", "ます", ("助動詞",)),
                tok("。", "。", ("補助記号",)),
            ],
        )
        stage = GrammarStep()
        data = ExcludeGrammarTokensStep(stage).process(
            stage.process(Artifact([source]))
        )
        self.assertEqual(
            [token["surface"] for token in data.data[0].tokens if token.get("grammar_reserved")],
            ["に", "甘え", "させ"],
        )
        word_token = next(
            token for token in data.data[0].tokens if token["surface"] == "言葉"
        )
        self.assertFalse(word_token.get("grammar_reserved"))

        words = {"言葉": object()}
        stage.add_cards(words)
        self.assertEqual(
            words[RULE.expression].sentences[0].surface_form, "に甘えさせ"
        )
        self.assertIn(RULE, RULES)
        self.assertIn(RULE.expression, GRAMMAR_EXPRESSIONS)
        self.assertEqual(
            LEGACY_GRAMMAR_EXPRESSIONS[RULE.expression + " (grammar)"], RULE.expression
        )
