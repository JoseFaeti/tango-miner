# ruff: noqa: N999 -- Follow the project module naming convention.
"""Consolidated meanings and their evidence for a single exported expression."""

import json
from dataclasses import dataclass, field
from hashlib import sha256
from html import escape


@dataclass
class MeaningGroup:
    senses: tuple
    entry_ids: set[str] = field(default_factory=set)
    frequency: int = 0

    @property
    def spellings(self):
        return tuple(sorted({form for sense in self.senses for form in sense.spellings}))

    @property
    def identity(self):
        payload = sorted((sense.key, sense.spellings) for sense in self.senses)
        return sha256(json.dumps(payload, ensure_ascii=False).encode("utf-8")).hexdigest()

    def to_html(self, number):
        label = "・".join(map(escape, self.spellings))
        heading = f"<b>{number}. {label}</b><br>" if label else f"<b>{number}.</b><br>"
        lines = []
        for sense in self.senses:
            prefix = ""
            if sense.spellings and sense.spellings != self.spellings:
                prefix = f"({'・'.join(map(escape, sense.spellings))}) "
            lines.append(prefix + "; ".join(map(escape, sense.glosses)))
        return f'<div data-tango-meaning="{self.identity}">{heading}{"<br>".join(lines)}</div>'


@dataclass
class CardResolution:
    total: int
    confirmed: int
    conflicting: int
    groups: tuple[MeaningGroup, ...]
    strategy_counts: dict
    entries: dict
    example_assignments: dict = field(repr=False)
    occurrence_diagnostics: list | None = field(default=None, repr=False)
    known_glosses: frozenset[str] = field(default_factory=frozenset, repr=False)

    @property
    def unresolved(self):
        return self.total - self.confirmed

    @property
    def complete(self):
        return self.total > 0 and not self.unresolved and not self.conflicting

    @property
    def definition(self):
        return "".join(group.to_html(i) for i, group in enumerate(self.groups, 1))

    def diagnostics(self, sentences):
        row = {
            "total": self.total,
            "confirmed": self.confirmed,
            "unresolved": self.unresolved,
            "conflicting": self.conflicting,
            "coverage": self.confirmed / self.total if self.total else None,
            "strategies": {
                name: {**counts, "coverage": counts["confirmed"] / counts["attempted"]
                       if counts["attempted"] else None}
                for name, counts in self.strategy_counts.items()
            },
            "entries": self.entries,
            "groups": [{
                "number": i,
                "entry_ids": sorted(group.entry_ids),
                "spellings": group.spellings,
                "frequency": group.frequency,
                "senses": [{"glosses": sense.glosses, "spellings": sense.spellings,
                            "qualifiers": sense.qualifiers} for sense in group.senses],
            } for i, group in enumerate(self.groups, 1)],
            "examples": [{"text": sentence.text, "spans": sentence.meaning_spans} for sentence in sentences],
        }
        if self.occurrence_diagnostics is not None:
            row["occurrences"] = self.occurrence_diagnostics
        return row


def summarize_resolutions(words):
    cards = [stats.dictionary_resolution for stats in words.values() if stats.dictionary_resolution is not None]
    if not cards:
        return None
    summary = {"cards": len(cards), "strategies": {}}
    for key in ("total", "confirmed", "unresolved", "conflicting"):
        summary[key] = sum(getattr(card, key) for card in cards)
    for card in cards:
        for name, counts in card.strategy_counts.items():
            strategy = summary["strategies"].setdefault(name, {"attempted": 0, "confirmed": 0})
            for key, count in counts.items():
                strategy[key] += count
    return summary


def sentence_key(sentence, index):
    return str(sentence.origin), sentence.source_index if sentence.source_index is not None else index
