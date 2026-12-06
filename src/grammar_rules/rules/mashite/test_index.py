import unittest

from src.Artifact import Artifact
from src.Grammar import ExcludeGrammarTokensStep, GrammarStep
from src.grammar_rules.alignment import aligned_tokens
from src.grammar_rules.registry import RULES
from src.grammar_rules.rules.mashite.index import RULE, match_mashite
from src.grammar_rules.rules.te_iru.test_index import sentence, tok
from src.GrammarConstants import GRAMMAR_EXPRESSIONS, LEGACY_GRAMMAR_EXPRESSIONS


class MashiteTests(unittest.TestCase):
    def test_analyzer_forms_and_controls(self):
        try:
            from sudachipy import dictionary, tokenizer
            analyzer = dictionary.Dictionary(config_path='sudachi.config.json', dict='full').create()
        except (ImportError, OSError, RuntimeError) as exc:
            self.skipTest(f'Sudachi full dictionary unavailable: {exc}')
        cases = {
            '彼でさえ無理だ。まして私にはできない。': ['まして'],
            '大人でも難しい。まして子供には無理だ。': ['まして'],
            'まして今の状況では不可能だ。': ['まして'],
            '彼でさえ知らないのだから、まして私が知るはずもない。': ['まして'],
            'ましてや子供には無理だ。': ['まして'],
            '増して難しい。': [], '初めまして。': [],
            'お話しまして、帰ります。': [],
            '外しておりまして。': [], 'と思いまして。': [],
            '聞きましてね。': [], 'はじめまして。': [],
            '申しまして。': [], 'ありまして。': [],
        }
        for text, expected in cases.items():
            with self.subTest(text=text):
                raw = [tok(m.surface(), m.dictionary_form(), m.part_of_speech())
                       for m in analyzer.tokenize(text, tokenizer.Tokenizer.SplitMode.C)]
                tokens, error = aligned_tokens(text, raw)
                self.assertIsNone(error)
                self.assertEqual([text[a:b] for a, b in match_mashite(tokens)], expected)

    def test_reservation_and_identity(self):
        source = sentence('ましてや子供には無理だ。', [
            tok('まして', 'まして', ('副詞',)), tok('や', 'や', ('助詞', '副助詞')),
            tok('子供には無理だ。', '子供', ('名詞',))])
        stage = GrammarStep()
        result = ExcludeGrammarTokensStep(stage).process(stage.process(Artifact([source])))
        self.assertEqual([t['surface'] for t in result.data[0].tokens if t.get('grammar_reserved')],
                         ['まして'])
        words = {'子供': object()}
        stage.add_cards(words)
        self.assertIn('子供', words)
        self.assertEqual(words[RULE.expression].sentences[0].surface_form, 'まして')
        self.assertIn(RULE, RULES)
        self.assertIn(RULE.expression, GRAMMAR_EXPRESSIONS)
        self.assertEqual(LEGACY_GRAMMAR_EXPRESSIONS[RULE.expression + ' (grammar)'], RULE.expression)
