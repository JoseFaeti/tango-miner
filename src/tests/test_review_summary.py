import unittest

from src.ReviewComparison import summarize_review_comparison


class ReviewComparisonTests(unittest.TestCase):
    def test_schema_v4_examples_without_scores(self):
        report = {'schema_version': 4, 'counts': {'changed': 1, 'added': 0, 'removed': 0},
                  'changes': {'added': [], 'removed': [], 'changed': [
                      {'candidate': 'word', 'fields': {'frequency': [2, 1], 'examples': [
                          {'text': 'same'}, {'text': ['old', 'new']}]}}]}}
        result = summarize_review_comparison(report, threshold=50)
        self.assertEqual(result['samples']['sentences_changed']['count'], 1)
        self.assertEqual(result['samples']['frequency']['items'][0]['example_context'],
                         {'before': ['same', 'old'], 'after': ['same', 'new']})

    def test_schema_v3_unwrapped_rows_and_example_changes(self):
        report = {'schema_version': 3, 'counts': {'changed': 1, 'added': 1, 'removed': 0},
                  'changes': {'added': {'candidate': 'new'}, 'removed': [], 'changed': {
                      'candidate': 'word', 'fields': {'frequency': [2, 1], 'examples': [
                          {'text': 'same', 'score': [1, 2]},
                          {'text': ['old', 'new'], 'score': 3}]}}}}
        result = summarize_review_comparison(report, threshold=50)
        self.assertEqual(result['added'], ['new'])
        self.assertEqual(result['samples']['sentences_changed']['count'], 1)
        self.assertIn('old', result['samples']['frequency']['items'][0]['example_context']['before'][1])
        report['changes']['changed']['fields'] = {'examples': {'text': 'same', 'score': [1, 2]}}
        self.assertEqual(summarize_review_comparison(report)['samples']['scores_or_metadata']['count'], 1)

    def test_minimal_score_only_changes_are_excluded_in_both_directions(self):
        def item(name, before, after, extra=None):
            fields = {'score': {'before': before, 'after': after}}
            if extra:
                fields['tags'] = {'before': 'old', 'after': 'new'}
            return {'candidate': name, 'fields': fields}
        changes = [item('up', 100, 150), item('down', 100, 50), item('large', 100, 151),
                   item('mixed', 100, 101, True), item('unknown', 'n/a', 101)]
        report = {'counts': {'changed': 5}, 'changes': {'added': [], 'removed': [], 'changed': changes}}
        result = summarize_review_comparison(report, threshold=50)
        self.assertEqual(result['counts']['changed'], 5)
        self.assertEqual(result['minimal_changes']['excluded_score_only_entries'], 2)
        self.assertEqual(result['minimal_changes']['included_changed_entries'], 3)
        self.assertEqual(result['field_counts'], {'score': 3, 'tags': 1})
        self.assertEqual({x['candidate'] for x in result['samples']['score']['items']},
                         {'large', 'mixed', 'unknown'})
        self.assertEqual(summarize_review_comparison(report, threshold=1)['minimal_changes']['excluded_score_only_entries'], 0)

    def test_default_threshold_boundary_and_validation(self):
        changes = [{'candidate': str(n), 'fields': {'score': {'before': 100, 'after': 100 + n}}}
                   for n in (20, 21, -20, -21)]
        report = {'counts': {'changed': 4}, 'changes': {'added': [], 'removed': [], 'changed': changes}}
        result = summarize_review_comparison(report)
        self.assertEqual(result['minimal_changes']['excluded_score_only_entries'], 2)
        for threshold in (-1, float('nan'), float('inf'), True):
            with self.assertRaises(ValueError):
                summarize_review_comparison(report, threshold)

    def test_numeric_sampling_is_bounded_and_includes_both_directions(self):
        changes = [{'candidate': str(i), 'fields': {'frequency': {'before': 20, 'after': 20 + i}}}
                   for i in range(-10, 11) if i]
        report = {'counts': {'changed': len(changes)}, 'changes': {'added': [], 'removed': [], 'changed': changes}}
        result = summarize_review_comparison(report)
        sample = result['samples']['frequency']
        self.assertEqual(sample['count'], 20)
        self.assertEqual(len(sample['items']), 5)
        self.assertTrue({'-10', '10'} <= {item['candidate'] for item in sample['items']})
        self.assertEqual(result, summarize_review_comparison(report))
        self.assertIn('unavailable', result['frequency_trace'])

    def test_example_categories_ignore_scores_and_show_bounded_context(self):
        def example(sentence, score):
            return f"{sentence}<br><span class='tag'>source - {score}</span>"
        a, b = example('first', 1), example('second', 2)
        changed = [
            {'candidate': 'order', 'fields': {'examples': {'before': a + '<br><br>' + b,
                                                              'after': b + '<br><br>' + a}}},
            {'candidate': 'score', 'fields': {'examples': {'before': a, 'after': example('first', 3)}}},
            {'candidate': 'lost', 'fields': {'frequency': {'before': 2, 'after': 1},
                                            'examples': {'before': a, 'after': b}}},
        ]
        report = {'counts': {'changed': 3}, 'changes': {'added': [], 'removed': [], 'changed': changed}}
        result = summarize_review_comparison(report)
        self.assertEqual({key: result['samples'][key]['count'] for key in
                          ('reordered', 'scores_or_metadata', 'sentences_changed')},
                         {'reordered': 1, 'scores_or_metadata': 1, 'sentences_changed': 1})
        self.assertIn('first', result['samples']['frequency']['items'][0]['example_context']['before'][0])


if __name__ == '__main__':
    unittest.main()
