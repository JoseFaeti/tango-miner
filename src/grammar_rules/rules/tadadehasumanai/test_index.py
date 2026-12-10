import unittest
from pathlib import Path

from src.Artifact import Artifact
from src.Grammar import ExcludeGrammarTokensStep, GrammarStep
from src.grammar_rules.alignment import aligned_tokens
from src.grammar_rules.rules.tadadehasumanai.index import RULE, match_tadadehasumanai
from src.grammar_rules.rules.te_iru.test_index import sentence, tok
from src.steps.MergeTokensStep.index import combine_tokens_jmdict, get_jmdict


class TadadehasumanaiTests(unittest.TestCase):
    def test_sudachi_forms_and_controls(self):
        try:
            from sudachipy import dictionary, tokenizer
            analyzer = dictionary.Dictionary(
                config_path='sudachi.config.json', dict='full').create()
        except (ImportError, OSError, RuntimeError) as exc:
            self.skipTest(f'Sudachi full dictionary unavailable: {exc}')
        cases = {
            'ただでは済まないだろう。': 'ただでは済まないだろう',
            'ただではすまない。': 'ただではすまない',
            'ただではすみませんよ。': 'ただではすみません',
            'ただでは済んでおるまい。': 'ただでは済んでおるまい',
            'ただでは済まなかった。': 'ただでは済まなかった',
            'ただでは済まされない。': 'ただでは済まされない',
            'ただでは済むまい。': 'ただでは済むまい',
            'ただでは済まないでしょう。': 'ただでは済まないでしょう',
            'ただでは手に入らない。': None,
            'ただでは教えてくれない。': None,
            'ただでは済む。': None,
            'ただでは住まない。': None,
            'ただで済まない。': None,
        }
        for text, expected in cases.items():
            with self.subTest(text=text):
                raw = [tok(m.surface(), m.dictionary_form(), m.part_of_speech())
                       for m in analyzer.tokenize(text, tokenizer.Tokenizer.SplitMode.C)]
                tokens, error = aligned_tokens(text, raw)
                self.assertIsNone(error)
                matches = [text[start:end] for start, end in match_tadadehasumanai(tokens)]
                self.assertEqual(matches, [] if expected is None else [expected])

    def test_dictionary_prefix_yields_full_idiom_and_literal_stays_lexical(self):
        try:
            from sudachipy import dictionary, tokenizer
            analyzer = dictionary.Dictionary(
                config_path='sudachi.config.json', dict='full').create()
            fixture = Path(__file__).resolve().parents[4] / 'tests' / 'fixtures' / 'jmdict-ci.xml'
            jmdict = get_jmdict(fixture)
        except (ImportError, OSError, RuntimeError) as exc:
            self.skipTest(f'Sudachi or JMdict unavailable: {exc}')

        def source(text):
            parts = []
            for m in analyzer.tokenize(text, tokenizer.Tokenizer.SplitMode.C):
                part = tok(m.surface(), m.dictionary_form(), m.part_of_speech())
                part.update(base_form=m.dictionary_form(), reading=m.reading_form())
                parts.append(part)
            return sentence(text, parts)

        idiom = source('あんなものはただでは済まないだろう。')
        stage = GrammarStep(rules=(RULE,), prefer_expressions=True, dictionary_path=fixture)
        result = stage.process(Artifact([idiom]))
        self.assertEqual(stage.occurrences[RULE.id].count, 1)
        start, end = stage.spans[0][0][1:]
        self.assertEqual(idiom.text[start:end], 'ただでは済まないだろう')
        reserved = ExcludeGrammarTokensStep(stage).process(result).data[0].tokens
        self.assertEqual([t['surface'] for t in reserved if t.get('grammar_reserved')],
                         ['ただ', 'で', 'は', '済ま', 'ない', 'だろう'])
        idiom_merged = combine_tokens_jmdict(reserved, jmdict)
        self.assertFalse(any(t['lemma'] == 'ただでは' for t in idiom_merged))
        cards = {}
        stage.add_cards(cards)
        self.assertEqual(cards[RULE.expression].sentences[0].surface_form,
                         'ただでは済まないだろう')
        self.assertNotIn('ただでは', cards)

        literal = source('ただでは買えない。')
        literal_stage = GrammarStep(rules=(RULE,), prefer_expressions=True,
                                    dictionary_path=fixture)
        literal_stage.process(Artifact([literal]))
        self.assertEqual(literal_stage.occurrences[RULE.id].count, 0)
        merged = combine_tokens_jmdict(literal.tokens, jmdict)
        candidate = next(t for t in merged if t['lemma'] == 'ただでは')
        self.assertTrue(candidate['dictionary_expression'])
