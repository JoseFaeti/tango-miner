import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from scripts.tests.test_compare_runs import make_run

ROOT = Path(__file__).resolve().parents[2]


class ComparisonCommandTests(unittest.TestCase):
    def run_command(self, name, *args):
        return subprocess.run([sys.executable, '-m', 'tango_miner.' + name, *map(str, args)],
                              cwd=ROOT, capture_output=True, text=True, encoding='utf-8', check=False)

    def test_compare_and_summarize_completed_archives(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            before = make_run(root, '2026-10-27_1200_a', [('cat', 1)])
            after = make_run(root, '2026-10-27_1201_b', [('cat', 2)])
            output = root / 'comparison.json'
            result = self.run_command('compare_archives', before, after, '--output', output)
            self.assertEqual(result.returncode, 0, result.stderr)
            report = json.loads(output.read_text(encoding='utf-8'))
            self.assertEqual((report['baseline'], report['current']), (before.name, after.name))
            summary = self.run_command('summarize_comparison', output, '--threshold', 20)
            self.assertEqual(summary.returncode, 0, summary.stderr)
            self.assertEqual(json.loads(summary.stdout)['counts'], report['counts'])

    def test_invalid_and_incomplete_inputs_fail_without_traceback(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            before = make_run(root, '2026-10-27_1200_a', [], status='failed')
            after = make_run(root, '2026-10-27_1201_b', [])
            result = self.run_command('compare_archives', before, after, '--output', root / 'out.json')
            self.assertNotEqual(result.returncode, 0)
            self.assertNotIn('Traceback', result.stderr)
            bad = root / 'bad.json'
            bad.write_text('{', encoding='utf-8')
            result = self.run_command('summarize_comparison', bad)
            self.assertNotEqual(result.returncode, 0)
            self.assertNotIn('Traceback', result.stderr)


if __name__ == '__main__':
    unittest.main()
