# ruff: noqa: N999 -- Preserve established public module names.
"""Estimate coverage of the bundled community JLPT lists."""
import csv
import json
from pathlib import Path


DATA = Path(__file__).resolve().parent.parent / 'data' / 'jlpt'
LEVELS = ('n1', 'n2', 'n3', 'n4', 'n5')


def _pattern(value):
    return value.strip().lstrip('〜～~').strip()


def calculate_coverage(output, grammar_rules, data_dir=DATA):
    """Count reference entries matched by exported words and observed rules."""
    with Path(output).open(encoding='utf-8', newline='') as stream:
        words = {(row[1], row[2]) for row in csv.reader(stream) if len(row) >= 3}
    observed = {_pattern(rule['expression']) for rule in (grammar_rules or {}).values()
                if rule.get('occurrences', 0) > 0}
    result = {}
    for level in LEVELS:
        vocab = json.loads((data_dir / f'vocab-{level}.json').read_text(encoding='utf-8'))
        grammar = json.loads((data_dir / f'grammar-{level}.json').read_text(encoding='utf-8'))
        matched_words = sum((entry['word'], entry['reading']) in words for entry in vocab)
        matched_grammar = sum(_pattern(entry['pattern']) in observed for entry in grammar)
        result[level.upper()] = {
            'vocabulary': {'matched': matched_words, 'total': len(vocab)},
            'grammar': ({'matched': matched_grammar, 'total': len(grammar)}
                        if grammar_rules is not None else None),
        }
    return result
