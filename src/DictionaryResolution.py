# ruff: noqa: N999 -- Follow the project module naming convention.
"""Source-backed JMdict occurrence resolution, independent of card export."""

import json
from collections import defaultdict
from dataclasses import dataclass, replace
from hashlib import sha256
from unicodedata import name, normalize

from src.steps.TokenizeStep.index import kata_to_hira
from src.TokenProvenance import token_components

CONTENT_POS = {"名詞", "動詞", "形容詞", "形状詞", "副詞", "代名詞"}
# Conjunction analyses can also describe merged fragments. Existing contextual
# rules provide the additional source evidence for these cases.
POS_PREFIXES = {
    "名詞": "noun",
    "形容詞": "adjective (keiyoushi)",
    "形状詞": "adjectival nouns",
    "副詞": "adverb",
    "連体詞": "pre-noun adjectival",
    "感動詞": "interjection",
    "助動詞": "auxiliary",
    "助詞": "particle",
}


def spelling_characters(text):
    return tuple(character for character in text
                 if character == "々" or name(character, "").startswith("CJK UNIFIED IDEOGRAPH"))


def entry_id(entry):
    seq = entry.get("ent_seq")
    if seq is not None:
        return str(seq)
    # Minimal dictionaries in tests and older integrations can lack ent_seq.
    payload = json.dumps(entry, ensure_ascii=False, sort_keys=True).encode("utf-8")
    return "anonymous-" + sha256(payload).hexdigest()


def written_forms(entry):
    return tuple(form["form"] for form in entry.get("kanji", ()) if spelling_characters(form["form"]))


@dataclass(frozen=True)
class MeaningSense:
    glosses: tuple[str, ...]
    qualifiers: tuple[tuple[str, ...], ...]
    spellings: tuple[str, ...]
    order: int = 0

    @property
    def key(self):
        return tuple(sorted({normalize("NFC", " ".join(g.split())) for g in self.glosses})), self.qualifiers


@dataclass(frozen=True)
class EntryMatch:
    entry_id: str
    senses: tuple[MeaningSense, ...]


@dataclass(frozen=True)
class Resolution:
    eligible: tuple[EntryMatch, ...]
    excluded: tuple[tuple[str, str], ...] = ()
    confirmed: EntryMatch | None = None
    strategy: str | None = None
    conflict: bool = False
    source_spelling: str | None = None


def spelling_evidence(surface, components, available_forms):
    if surface in available_forms and spelling_characters(surface):
        return surface
    if len(components) != 1 or components[0].surface != surface:
        return None
    # Inflection can change the kana ending. The kanji themselves must be in
    # the source, in order, and the written stem must match the source prefix.
    observed = spelling_characters(surface)
    if not observed:
        return None
    for lemma in (components[0].lemma, components[0].base_form):
        if lemma not in available_forms or spelling_characters(lemma) != observed:
            continue
        last_kanji = max(i for i, character in enumerate(lemma) if spelling_characters(character))
        if surface.startswith(lemma[:last_kanji + 1]):
            return lemma
    return None


def reading_forms(entry, reading):
    forms = written_forms(entry)
    if not reading:
        return forms, True
    readings = [item for item in entry.get("reading", ()) if kata_to_hira(item["form"]) == reading]
    if not readings:
        return (), False
    allowed = set()
    for item in readings:
        if not item.get("no_kanji"):
            allowed.update(item.get("restricted_to") or forms)
    return tuple(form for form in forms if form in allowed), True


def pos_matches(pos, tags):
    if not tags:
        return None
    tags = tuple(tag.lower() for tag in tags)
    category = pos[0] if pos else ""
    if category == "動詞":
        conjugation = pos[4] if len(pos) > 4 else ""
        for prefix, english in (("五段", "godan verb"), ("上一段", "ichidan verb"),
                                ("下一段", "ichidan verb"), ("サ行変格", "suru verb")):
            if conjugation.startswith(prefix):
                return any(tag.startswith(english) for tag in tags)
        return any("verb" in tag and not tag.startswith(("adverb", "noun", "auxiliary")) for tag in tags)
    prefix = POS_PREFIXES.get(category)
    return any(tag.startswith(prefix) for tag in tags) if prefix else None


def applicable_senses(entry, spelling, reading, pos):
    forms, matching_reading = reading_forms(entry, reading)
    if not matching_reading:
        return (), "reading"
    if spelling and spelling not in forms:
        return (), "source_spelling"
    inherited_pos = ()
    senses = []
    for order, sense in enumerate(entry.get("senses", ())):
        inherited_pos = tuple(sense.get("pos") or inherited_pos)
        restricted_readings = tuple(map(kata_to_hira, sense.get("stagr", ())))
        if reading and restricted_readings and reading not in restricted_readings:
            continue
        restrictions = sense.get("stagk", ())
        spellings = (spelling,) if spelling else forms
        if restrictions:
            spellings = tuple(form for form in spellings if form in restrictions)
            if not spellings:
                continue
        glosses = tuple(filter(None, sense.get("gloss", ())))
        if not glosses or pos_matches(pos, inherited_pos) is False:
            continue
        qualifiers = tuple(tuple(sorted(set(values))) for values in (
            inherited_pos, sense.get("misc", ()), sense.get("field", ()), sense.get("dialect", ())
        ))
        senses.append(MeaningSense(glosses, qualifiers, tuple(sorted(spellings)), order))
    return tuple(senses), "sense_restrictions_or_part_of_speech"


class DirectResolver:
    """Apply source filters and existing contextual evidence without priority ranking."""

    name = 'direct'

    def __init__(self, dictionary):
        self.dictionary = dictionary

    def resolve(self, word, entries, surface, components, *, aligned):
        if not aligned or not components:
            return Resolution(tuple(EntryMatch(key, ()) for key in entries))
        single = components[0] if len(components) == 1 else None
        reading = kata_to_hira(single.reading) if single else ""
        pos = single.pos if single else ()
        forms = {form for entry in entries.values() for form in written_forms(entry)}
        spelling = spelling_evidence(surface, components, forms)
        contextual = None
        if not single or single.context or single.pos[:2] == ("動詞", "非自立可能"):
            selector = getattr(self.dictionary, "select_contextual_entry", None)
            if selector:
                contextual = selector(word, {components: 1})
        if contextual:
            chosen, _support = contextual
            key = entry_id(chosen)
            if chosen.get("ent_seq") is None:
                # Contextual selection can return a copy with fewer senses.
                compatible = [i for i in entries if entries[i]["kanji"] == chosen["kanji"]
                              and entries[i]["reading"] == chosen["reading"]
                              and all(sense in entries[i]["senses"] for sense in chosen["senses"])]
                key = compatible[0] if len(compatible) == 1 else key
            senses, _reason = applicable_senses(chosen, spelling, reading, ())
            if key in entries and senses:
                match = EntryMatch(key, senses)
                excluded = tuple((candidate, "source_analysis") for candidate in sorted(entries) if candidate != key)
                return Resolution((match,), excluded, match, self.name, source_spelling=spelling)
            if key in entries:
                return Resolution(tuple(EntryMatch(candidate, ()) for candidate in entries), conflict=True)
        eligible = []
        excluded = []
        for key, entry in entries.items():
            senses, reason = applicable_senses(entry, spelling, reading, pos)
            if senses:
                eligible.append(EntryMatch(key, senses))
            else:
                excluded.append((key, reason))
        # A multi-token kana lookup with no compatible analysis or reading is
        # only a possibility, even if its spellings leave one dictionary row.
        confirmed = eligible[0] if len(eligible) == 1 and (spelling or reading) else None
        return Resolution(tuple(eligible), tuple(sorted(excluded)), confirmed, self.name if confirmed else None,
                          source_spelling=spelling)


class CounterpartResolver:
    """Match only directly verified written evidence in the same source."""

    name = 'written_context'

    def __init__(self, before, after):
        self.before = before
        self.after = after
        self.index = defaultdict(dict)

    def index_match(self, key, match):
        if key is not None:
            self.index[key][match.entry_id, match.senses] = match

    def resolve(self, key, direct):
        if key is None:
            return direct
        matches = self.index.get(key, {})
        ids = {entry for entry, _senses in matches}
        if len(ids) > 1:
            return replace(direct, conflict=True)
        if not ids:
            return direct
        entry = next(iter(ids))
        eligible = next((match for match in direct.eligible if match.entry_id == entry), None)
        if eligible is None:
            return replace(direct, conflict=True)
        supported = set.intersection(*({sense.key for sense in match.senses} for match in matches.values()))
        if not supported:
            return replace(direct, conflict=True)
        senses = tuple(sense for sense in eligible.senses if sense.key in supported)
        if not senses:
            return direct
        spellings_by_sense = defaultdict(set)
        for match in matches.values():
            for sense in match.senses:
                spellings_by_sense[sense.key].update(sense.spellings)
        supported_match = EntryMatch(entry, tuple(
            replace(sense, spellings=tuple(sorted(set(sense.spellings) & spellings_by_sense[sense.key])))
            for sense in senses
        ))
        return replace(direct, confirmed=supported_match, strategy=self.name)


class SourceContext:
    """Index the original component spans for one source line."""

    def __init__(self, sentence):
        self.origin = sentence.origin
        cursor = 0
        self.tokens = []
        self.starts = {}
        self.ends = {}
        for token in sentence.tokens:
            for component in token_components(token):
                surface = component.surface
                start = sentence.text.find(surface, cursor) if surface else -1
                if start < 0 or sentence.text[cursor:start].strip():
                    return
                end = start + len(surface)
                cursor = end
                self.starts[start] = len(self.tokens)
                self.tokens.append(component)
                self.ends[end] = len(self.tokens)

    def key(self, span, components, before, after):
        if self.origin is None or not span or len(components) != 1:
            return None
        start = self.starts.get(span[0], -1)
        end = self.ends.get(span[1], -1)
        if start < before or end != start + 1 or end + after > len(self.tokens):
            return None
        target = self.tokens[start]
        if target.surface != components[0].surface or not target.reading or not target.pos:
            return None
        left = self.normalized_window(self.tokens[start - before:start])
        right = self.normalized_window(self.tokens[end:end + after])
        if left is None or right is None:
            return None
        return self.origin, kata_to_hira(target.reading), target.pos[:1], target.pos[4:6], left, right

    @staticmethod
    def normalized_window(tokens):
        if any(not token.pos or token.pos[0] in {"補助記号", "記号", "空白"} for token in tokens):
            return None
        if not any(token.pos[0] in CONTENT_POS for token in tokens):
            return None
        return tuple((normalize("NFC", token.surface), token.pos[0]) for token in tokens)
