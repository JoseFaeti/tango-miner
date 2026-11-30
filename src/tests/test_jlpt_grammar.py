import json
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from src.Artifact import Artifact
from src.Grammar import GrammarStep
from src.grammar_rules.jlpt import bindings
from src.grammar_rules.registry import RULES
from src.JlptCoverage import DATA
from src.JlptGrammar import detected_points
from src.Pipeline import Pipeline
from src.TokenizedSentence import TokenizedSentence


def sentence(auxiliary, lemma):
    tokens = [
        {'surface': '読ん', 'lemma': '読む', 'pos': ('動詞', '一般', '*', '*', '五段', '連用形-撥音便')},
        {'surface': 'で', 'lemma': 'で', 'pos': ('助詞', '接続助詞')},
        {'surface': auxiliary, 'lemma': lemma, 'pos': ('動詞', '非自立可能', '*', '*', '一段', '終止形-一般')},
        {'surface': '。', 'lemma': '。', 'pos': ('補助記号', '句点')},
    ]
    return TokenizedSentence('読んで' + auxiliary + '。', 'source', Path('source.txt'), tokens)


class JlptGrammarTests(unittest.TestCase):
    def test_bindings_resolve_and_are_attached_to_rules(self):
        rules = {rule.id: rule for rule in RULES}
        valid = {path.stem[-2:].upper() + ':' + entry['id']
                 for path in DATA.glob('grammar-n*.json')
                 for entry in json.loads(path.read_text(encoding='utf-8'))}
        self.assertTrue(bindings())
        for rule_id, entries in bindings().items():
            self.assertIn(rule_id, rules)
            self.assertEqual(tuple(entries), rules[rule_id].jlpt_points)
            for entry in entries:
                self.assertIn(entry['point'], valid)
                self.assertLessEqual(set(entry), {'point', 'lemma', 'previous_surface', 'surface_prefix'})

    def test_grouped_rule_credits_only_the_observed_form(self):
        items = [sentence('くれる', 'くれる'), sentence('くれる', 'くれる')]
        step = GrammarStep()
        pipeline = Pipeline([step])
        pipeline.run(Artifact(items))
        points = pipeline.stage_records[0]['jlpt_points']
        self.assertIn('N4:te-kureru', points)
        self.assertNotIn('N4:te-ageru', points)
        self.assertNotIn('N4:te-morau', points)
        self.assertEqual(points.count('N4:te-kureru'), 1)
        self.assertEqual(points, detected_points(step.rules, step.occurrences, step.spans, items))

    def test_unmapped_ambiguous_potential_and_passive_are_not_credited(self):
        rule = next(rule for rule in RULES if rule.id == 'rareru_reru')
        self.assertFalse(rule.jlpt_points)

    def test_coverage_failure_does_not_fail_grammar_stage(self):
        pipeline = Pipeline([GrammarStep()])
        with patch('src.JlptGrammar.detected_points', side_effect=OSError('missing mapping')):
            pipeline.run(Artifact([sentence('くれる', 'くれる')]))
        record = pipeline.stage_records[0]
        self.assertEqual(record['status'], 'completed')
        self.assertIn('missing mapping', record['jlpt_error'])
        self.assertNotIn('jlpt_points', record)

    def test_conditional_bindings_use_the_correct_source_span(self):
        rule = SimpleNamespace(id='example', jlpt_points=(
            {'point': 'N5:before', 'surface_prefix': '前に'},
            {'point': 'N5:after', 'surface_prefix': '後で'},
            {'point': 'N5:subject', 'previous_surface': 'が'},
        ))
        tokens = [{'surface': 'が', 'lemma': 'が', 'pos': ('助詞',)},
                  {'surface': '前に', 'lemma': '前', 'pos': ('名詞',)},
                  {'surface': '後で', 'lemma': '後', 'pos': ('名詞',)}]
        source = TokenizedSentence('が前に後で', '', Path('source'), tokens)
        points = detected_points([rule], {'example': SimpleNamespace(count=1)},
                                 {0: [('example', 1, 3)]}, [source])
        self.assertEqual(points, ['N5:before', 'N5:subject'])

    def test_parallel_and_serial_credit_the_same_grouped_form(self):
        items = [sentence('くれる', 'くれる')] * 512
        reports = []
        for workers in (1, 2):
            pipeline = Pipeline([GrammarStep()], workers=workers)
            pipeline.run(Artifact(items))
            reports.append(pipeline.stage_records[0]['jlpt_points'])
        self.assertEqual(reports[0], reports[1])
        self.assertIn('N4:te-kureru', reports[0])
        self.assertNotIn('N4:te-morau', reports[0])


if __name__ == '__main__':
    unittest.main()
