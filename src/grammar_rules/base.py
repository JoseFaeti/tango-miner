"""Shared grammar rule contract."""
from dataclasses import dataclass


@dataclass(frozen=True)
class GrammarRule:
    id: str
    expression: str
    reading: str
    meaning: str
    match: object
    order: int = 1000000

    @property
    def jlpt_points(self):
        """Reference points and optional source-lemma conditions for this rule."""
        from src.grammar_rules.jlpt import bindings_for_rule
        return bindings_for_rule(self.id)
