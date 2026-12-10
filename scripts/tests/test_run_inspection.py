import contextlib
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts.check_corpus import config_toml
from scripts.check_corpus import main as check_main
from scripts.tests.test_compare_runs import make_run
from src.RunConfig import resolve_config

ROOT = Path(__file__).resolve().parents[2]


class RunInspectionTests(unittest.TestCase):
    def test_archive_discovery_and_explicit_path_precedence(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            configured = root / 'configured'
            explicit = root / 'explicit'
            configured.mkdir()
            explicit.mkdir()
            make_run(configured, '2026-10-27_1200_abc', [('configured', 1)])
            make_run(configured, '2026-10-28_1200_abc', [('configured', 2)])
            run = make_run(explicit, '2026-10-29_1200_abc', [('explicit', 3)])
            env = {**os.environ, 'TANGO_MINER_RUNS_DIR': str(configured)}
            commands = [
                [str(ROOT / 'scripts' / 'inspect_run.py')],
                [str(ROOT / 'scripts' / 'compare_runs.py'), '--compact'],
                [str(ROOT / 'tango_miner.py'), 'report', 'summary'],
            ]
            for command in commands:
                with self.subTest(command=command):
                    result = subprocess.run([sys.executable, '-X', 'utf8', *command], cwd=root, env=env,
                                            capture_output=True, text=True, encoding='utf8', check=False)
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertIn('2026-10-28_1200_abc', result.stdout)
            for extra in (['--runs-dir', str(explicit)], [str(run)]):
                result = subprocess.run([sys.executable, '-X', 'utf8', *commands[0], *extra], cwd=root, env=env,
                                        capture_output=True, text=True, encoding='utf8', check=False)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn('explicit | valid', result.stdout)
            result = subprocess.run([sys.executable, '-X', 'utf8', *commands[2], '--run', str(run)], cwd=root, env=env,
                                    capture_output=True, text=True, encoding='utf8', check=False)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn(run.name, result.stdout)
            result = subprocess.run([sys.executable, '-X', 'utf8', *commands[1], str(run), str(run)], cwd=root, env=env,
                                    capture_output=True, text=True, encoding='utf8', check=False)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn(str(run), result.stdout)

    def test_default_archive_is_relative_to_current_directory(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'runs').mkdir()
            make_run(root / 'runs', '2026-10-27_1200_abc', [('default', 1)])
            env = os.environ.copy()
            env.pop('TANGO_MINER_RUNS_DIR', None)
            result = subprocess.run([sys.executable, '-X', 'utf8', str(ROOT / 'scripts' / 'inspect_run.py')],
                                    cwd=root, env=env, capture_output=True, text=True, encoding='utf8', check=False)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn('default | valid', result.stdout)

    def test_missing_and_empty_archive_guidance(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for archive, message in ((root / 'missing', 'Archive directory is unavailable'),
                                     (root, 'No completed runs')):
                env = {**os.environ, 'TANGO_MINER_RUNS_DIR': str(archive)}
                for command in ([str(ROOT / 'scripts' / 'inspect_run.py')],
                                [str(ROOT / 'scripts' / 'compare_runs.py')],
                                [str(ROOT / 'tango_miner.py'), 'report', 'summary']):
                    with self.subTest(archive=archive, command=command):
                        result = subprocess.run([sys.executable, '-X', 'utf8', *command], cwd=root, env=env,
                                                capture_output=True, text=True, encoding='utf8', check=False)
                        self.assertEqual(result.returncode, 1)
                        self.assertIn(message, result.stderr)
                        self.assertIn('--runs-dir', result.stderr)
                        self.assertIn('TANGO_MINER_RUNS_DIR', result.stderr)

    def test_inspect_latest_limits_output_and_handles_missing_words(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            make_run(root, '2026-10-27_1200_abc', [('猫', 10), ('犬', 3)])
            result = subprocess.run([sys.executable, '-X', 'utf8', str(ROOT / 'scripts' / 'inspect_run.py'),
                                     '--runs-dir', str(root), '--word', '猫', '--word', '鳥',
                                     '--examples', '0', '--width', '5'], capture_output=True, text=True, encoding='utf8', check=False)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn('猫 | valid | frequency 10', result.stdout)
            self.assertIn('Absent: 鳥', result.stdout)
            self.assertNotIn('example:', result.stdout)
            self.assertIn('defi…', result.stdout)

    def test_occurrences_summarize_evidence_without_printing_whole_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            run = make_run(root, '2026-10-27_1200_abc', [('猫', 10)])
            row = {'candidate': '猫', 'sentence': '猫はここにいる。',
                   'components': [{'lemma': '猫', 'pos': ['名詞', '普通名詞']}]}
            (run / 'occurrences.jsonl').write_text('\n'.join(json.dumps(row, ensure_ascii=False) for _ in range(5)), encoding='utf8')
            result = subprocess.run([sys.executable, '-X', 'utf8', str(ROOT / 'scripts' / 'inspect_run.py'),
                                     str(run), '--word', '猫', '--occurrences', '--examples', '1'],
                                    capture_output=True, text=True, encoding='utf8', check=False)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn('猫 occurrences: 5', result.stdout)
            self.assertEqual(result.stdout.count('sample:'), 1)

    def test_inspection_displays_optional_review_reasons(self):
        with tempfile.TemporaryDirectory() as tmp:
            run = make_run(Path(tmp), '2026-10-27_1200_abc', [('猫', 10)])
            row = {'candidate': '猫', 'review_reasons': ['expression_frequency_or_source_coverage']}
            (run / 'candidate-diagnostics.jsonl').write_text(json.dumps(row), encoding='utf8')
            result = subprocess.run([sys.executable, '-X', 'utf8', str(ROOT / 'scripts' / 'inspect_run.py'),
                                     str(run), '--word', '猫'], capture_output=True, text=True, encoding='utf8', check=False)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn('review reasons: expression_frequency_or_source_coverage', result.stdout)

    def test_check_corpus_disables_anki_and_redirects_output(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            config = root / 'config.toml'
            config.write_text('config_version = 1\n[input]\npath = "corpus"\n[anki]\nenabled = true\noutput_only = false\n', encoding='utf8')
            output = root / 'output'
            def fake_run(command, **kwargs):
                child_config = resolve_config(command[command.index('--config') + 1])
                self.assertFalse(child_config.anki.enabled)
                self.assertFalse(child_config.anki.output_only)
                self.assertEqual(child_config.input.path, 'corpus')
                self.assertIsNotNone(kwargs['stdout'])
                runs = output / 'runs'
                runs.mkdir()
                make_run(runs, '2026-10-27_1200_abc', [('猫', 10)])
                return subprocess.CompletedProcess(command, 0)
            with patch('scripts.check_corpus.subprocess.run', side_effect=fake_run), contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(check_main(['--config', str(config), '--output-dir', str(output)]), 0)
            self.assertEqual(len(list(output.glob('tango-check-*.log'))), 1)

    def test_config_round_trip_preserves_resolved_settings(self):
        config = resolve_config()
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / 'config.toml'
            path.write_text(config_toml(config), encoding='utf8')
            self.assertEqual(resolve_config(path), config)


if __name__ == '__main__':
    unittest.main()
