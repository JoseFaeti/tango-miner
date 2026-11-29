import csv
import json
import tempfile
import unittest
from pathlib import Path

from src.JlptCoverage import LEVELS, calculate_coverage
from src.RunReport import render_report


class JlptCoverageTests(unittest.TestCase):
    def test_counts_reference_entries_and_distinguishes_readings(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for level in LEVELS:
                (root / f'vocab-{level}.json').write_text(json.dumps([
                    {'word': '会う', 'reading': 'あう'},
                    {'word': '会う', 'reading': 'かう'},
                ], ensure_ascii=False), encoding='utf-8')
                (root / f'grammar-{level}.json').write_text(json.dumps([
                    {'id': 'te-iru', 'pattern': '〜ている'}, {'id': 'nai', 'pattern': '〜ない'}
                ], ensure_ascii=False), encoding='utf-8')
            output = root / 'output.csv'
            with output.open('w', encoding='utf-8', newline='') as stream:
                csv.writer(stream).writerows([[1, '会う', 'あう'], [2, '会う', 'あう']])
            rules = {'a': {'expression': 'ている', 'occurrences': 2},
                     'b': {'expression': 'ない', 'occurrences': 0}}
            result = calculate_coverage(output, rules, root, grammar_points=['N5:te-iru', 'N5:te-iru'])
            self.assertEqual(result['N5']['vocabulary'], {'matched': 1, 'total': 2})
            self.assertEqual(result['N5']['grammar'], {'matched': 1, 'total': 2})
            self.assertEqual(result['N4']['grammar'], {'matched': 0, 'total': 2})
            self.assertIsNone(calculate_coverage(output, None, root)['N5']['grammar'])
            self.assertIsNone(calculate_coverage(output, rules, root)['N5']['grammar'])
            report = render_report({'jlpt_coverage': result})
            self.assertIn('1/2 (50.0%)', report)


if __name__ == '__main__':
    unittest.main()
