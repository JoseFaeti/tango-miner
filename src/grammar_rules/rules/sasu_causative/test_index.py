import unittest

from src.Artifact import Artifact
from src.Grammar import ExcludeGrammarTokensStep, GrammarStep
from src.grammar_rules.alignment import aligned_tokens
from src.grammar_rules.rules.sasu_causative.index import (
    RULE,
    match_sasu_causative,
)
from src.grammar_rules.rules.te_iru.test_index import sentence, tok


class ColloquialSasuTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        try:
            from sudachipy import dictionary, tokenizer
            cls.tokenizer_module = tokenizer
            cls.analyzer = dictionary.Dictionary(
                config_path='sudachi.config.json', dict='full'
            ).create()
        except (ImportError, OSError, RuntimeError) as exc:
            raise unittest.SkipTest(f'Sudachi full dictionary unavailable: {exc}')

    def matched_spans(self, text):
        raw = [tok(m.surface(), m.dictionary_form(), m.part_of_speech())
               for m in self.analyzer.tokenize(
                   text, self.tokenizer_module.Tokenizer.SplitMode.C
               )]
        aligned, error = aligned_tokens(text, raw)
        self.assertIsNone(error)
        return [text[start:end] for start, end in match_sasu_causative(aligned)]

    def test_source_examples_and_supported_inflections(self):
        cases = {
            'イヤなものを続けさすわけにもゆくまい。': ['さす'],
            'おいおい、自己紹介くらいさしてくれよ。': ['さし'],
            '（奈々）お疲れさま（ノブ）びっ…くりさすなって！': ['さす'],
            'びっくりさすな。': ['さす'],
            '自己紹介さす。': ['さす'],
            '自己紹介ぐらいさす。': ['さす'],
            '続けさした。': ['さし'],
            '続けささない。': ['ささ'],
            '自己紹介くらいさした。': ['さし'],
            '自己紹介くらいささない。': ['ささ'],
        }
        for text, expected in cases.items():
            with self.subTest(text=text):
                self.assertEqual(self.matched_spans(text), expected)

    def test_lexical_sasu_and_standard_causative_are_not_this_point(self):
        for text in (
            '子供の指をさす。',
            '針をさして。',
            '人を刺す。',
            '目指す。',
            'くりさすな。',
            '話を続けさせる。',
        ):
            with self.subTest(text=text):
                self.assertEqual(self.matched_spans(text), [])

    def test_source_boundaries_are_required(self):
        verb = tok('続け', '続ける',
                   ('動詞', '非自立可能', '*', '*', '下一段-カ行', '連用形-一般'))
        suffix = tok('さす', 'さす',
                     ('動詞', '一般', '*', '*', '五段-サ行', '終止形-一般'))
        aligned, error = aligned_tokens('続け さす', [verb, suffix])
        self.assertIsNone(error)
        self.assertEqual(list(match_sasu_causative(aligned)), [])

    def test_suffix_only_is_reserved_and_added_as_a_grammar_card(self):
        text = 'イヤなものを続けさすわけにもゆくまい。'
        raw = [tok(m.surface(), m.dictionary_form(), m.part_of_speech())
               for m in self.analyzer.tokenize(
                   text, self.tokenizer_module.Tokenizer.SplitMode.C
               )]
        source = sentence(text, raw)
        stage = GrammarStep(rules=(RULE,))
        artifact = Artifact([source, source])
        stage.process(artifact)
        ExcludeGrammarTokensStep(stage).process(artifact)

        reserved = [token['surface'] for token in artifact.data[0].tokens
                    if token.get('grammar_reserved')]
        self.assertEqual(reserved, ['さす'])

        words = {}
        stage.add_cards(words)
        self.assertIn('〜さす', words)
        self.assertEqual(words['〜さす'].frequency, 2)


if __name__ == '__main__':
    unittest.main()
