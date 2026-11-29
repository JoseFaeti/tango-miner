"""Curated JLPT reference bindings attached to grammar rule identities."""
import json
from functools import lru_cache
from pathlib import Path


@lru_cache(maxsize=1)
def bindings():
    path = Path(__file__).with_suffix('.json')
    return json.loads(path.read_text(encoding='utf-8'))


def bindings_for_rule(rule_id):
    return tuple(bindings().get(rule_id, ()))
