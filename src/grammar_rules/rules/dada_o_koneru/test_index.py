import unittest
from pathlib import Path

from src.Artifact import Artifact
from src.Grammar import ExcludeGrammarTokensStep, GrammarStep
from src.grammar_rules.alignment import aligned_tokens
from src.grammar_rules.registry import RULES
from src.grammar_rules.rules.dada_o_koneru.index import RULE, match_dada_o_koneru
from src.GrammarConstants import GRAMMAR_EXPRESSIONS, LEGACY_GRAMMAR_EXPRESSIONS
from src.TokenizedSentence import TokenizedSentence


def tok(surface, lemma, pos):
    return {"surface": surface, "lemma": lemma, "pos": pos}


def sentence(text, tokens):
    return TokenizedSentence(text, "source", Path("source.txt"), tokens)


class DadaOKoneruTests(unittest.TestCase):
    def test_analyzer_forms_and_lexical_controls(self):
        try:
            from sudachipy import dictionary, tokenizer

            analyzer = dictionary.Dictionary(
                config_path="sudachi.config.json", dict="full"
            ).create()
        except (ImportError, OSError, RuntimeError) as exc:
            self.skipTest(f"Sudachi full dictionary unavailable: {exc}")

        cases = {
            "ペペ「リンダがだだをこねても": "だだをこねて",
            "だだをこねてごめんなさい。": "だだをこねて",
            "だだをこねおって…": "だだをこねおって",
            "だだをこねる。": "だだをこねる",
            "駄々をこねた。": "駄々をこねた",
            "だだをこねれば。": "だだをこねれば",
            "だだをこねませんでした。": "だだをこねませんでした",
            "生地をこねてもいい。": None,
            "だだにこねる。": None,
            "だだを練る。": None,
            "だだを こねる。": None,
        }
        for text, expected in cases.items():
            with self.subTest(text=text):
                raw = [
                    tok(m.surface(), m.dictionary_form(), m.part_of_speech())
                    for m in analyzer.tokenize(text, tokenizer.Tokenizer.SplitMode.C)
                ]
                tokens, error = aligned_tokens(text, raw)
                self.assertIsNone(error)
                matches = [
                    text[start:end] for start, end in match_dada_o_koneru(tokens)
                ]
                self.assertEqual(matches, [] if expected is None else [expected])

    def test_reservation_example_and_identity(self):
        source_text = "だだをこねてごめんなさい。"
        source = sentence(
            source_text,
            [
                tok("だだ", "だだ", ("名詞",)),
                tok("を", "を", ("助詞",)),
                tok("こね", "こねる", ("動詞",)),
                tok("て", "て", ("助詞",)),
                tok("ごめんなさい", "ごめんなさい", ("感動詞",)),
                tok("。", "。", ("補助記号",)),
            ],
        )
        stage = GrammarStep(rules=(RULE,), prefer_expressions=False)
        data = ExcludeGrammarTokensStep(stage).process(
            stage.process(Artifact([source]))
        )
        self.assertEqual(
            [
                token["surface"]
                for token in data.data[0].tokens
                if token.get("grammar_reserved")
            ],
            ["だだ", "を", "こね", "て"],
        )

        words = {"だだ": object()}
        stage.add_cards(words)
        self.assertEqual(
            words[RULE.expression].sentences[0].surface_form, "だだをこねて"
        )
        self.assertIn(RULE, RULES)
        self.assertIn(RULE.expression, GRAMMAR_EXPRESSIONS)
        self.assertEqual(
            LEGACY_GRAMMAR_EXPRESSIONS[RULE.expression + " (grammar)"], RULE.expression
        )
