# ruff: noqa: N999 -- Follow the project module naming convention.
"""Source-backed JMdict occurrence resolution, independent of card export."""

import json
from collections import defaultdict
from dataclasses import dataclass, replace
from hashlib import sha256
from unicodedata import name, normalize

from src.JMDict import KANA_RE, has_only_noun_senses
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
ADJECTIVAL_SENSE_PREFIXES = (
    "adjectival nouns", "archaic/formal form of na-adjective", "na-adjective",
)
PLACE_GLOSS_TERMS = (
    "region", "place", "area", "location", "district", "site", "land", "territory",
    "country", "mountain", "recess", "valley", "island", "city", "town", "village",
    "river", "lake", "sea",
)
# Exact, attested source spellings mapped to a dictionary reading for span checks;
# they are recognized as lexical units but never rewritten in source text.
ATTESTED_KANA_SPAN_VARIANTS = {"いちんち": "いちにち"}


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
    if category == "名詞" and len(pos) > 1 and pos[1] == "数詞":
        return any(tag.startswith("numeric") for tag in tags)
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
    source_context_name = 'source_context'

    def __init__(self, dictionary):
        self.dictionary = dictionary

    def resolve(self, word, entries, surface, components, *, aligned, source_context=None):
        if not aligned or not components:
            return Resolution(tuple(EntryMatch(key, ()) for key in entries))
        if source_context and len(source_context) > 2 and source_context[2]:
            reason = source_context[2]
            if not isinstance(reason, str):
                reason = "embedded_dictionary_span"
            excluded = tuple((key, reason) for key in sorted(entries))
            return Resolution((), excluded)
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
        if not spelling and source_context:
            contextual = self._select_source_context_entry(entries, eligible, components, source_context)
            if contextual:
                excluded = [(key, reason) for key, reason in excluded
                            if key != contextual.entry_id]
                excluded.extend((key, "source_context") for key in entries if key != contextual.entry_id)
                return Resolution((contextual,), tuple(sorted(excluded)), contextual,
                                  self.source_context_name, source_spelling=spelling)
        # A multi-token kana lookup with no compatible analysis or reading is
        # only a possibility, even if its spellings leave one dictionary row.
        confirmed = eligible[0] if len(eligible) == 1 and (spelling or reading) else None
        return Resolution(tuple(eligible), tuple(sorted(excluded)), confirmed, self.name if confirmed else None,
                          source_spelling=spelling)

    def _select_source_context_entry(self, entries, eligible, components, source_context):
        if len(components) != 1:
            return None
        left, right = source_context[:2]
        if self._is_position_context(left, right):
            places = self._place_entries(entries, components[0])
            if len(places) == 1:
                return places[0]
        if len(eligible) < 2:
            return None
        if self._is_place_object_context(left, right):
            places = [self._place_match(match) for match in eligible]
            places = [match for match in places if match]
            if len(places) == 1:
                return places[0]
        if self._is_adjectival_context(left, right, components[0]):
            adjectival = [self._adjectival_match(match) for match in eligible]
            adjectival = [match for match in adjectival if match]
            if len(adjectival) == 1:
                return adjectival[0]
            normalized_form = components[0].normalized_form
            normalized = [match for match in adjectival if normalized_form and any(
                form["form"] == normalized_form for form in entries[match.entry_id].get("kanji", ()))]
            if len(normalized) == 1:
                return normalized[0]
        return None

    def _place_entries(self, entries, target):
        reading = kata_to_hira(target.reading)
        places = []
        for key, entry in entries.items():
            senses, _reason = applicable_senses(entry, None, reading, ("名詞",))
            match = self._place_match(EntryMatch(key, senses))
            if match and match.senses:
                places.append(match)
        return places

    @staticmethod
    def _is_position_context(left, right):
        if right and right[0].surface == "を":
            for token in right[1:]:
                if token.pos and token.pos[0] == "副詞":
                    continue
                if (token.pos and token.pos[0] == "動詞"
                        and token.lemma in {"ずらす", "動かす", "移す", "移動する", "調整する"}):
                    return True
                break

        if (len(right) < 2 or right[0].surface != "に"
                or not right[1].pos or right[1].pos[0] != "動詞"
                or right[1].lemma not in {"戻す", "戻る"}):
            return False
        left_cues = {token.lemma for token in left[-3:]}
        left_cues.update(token.surface for token in left[-3:])
        return bool(left_cues & {"正しい", "正し", "元", "もと", "本来"})

    @staticmethod
    def _is_adjectival_context(left, right, target):
        if not DirectResolver._has_adjectival_token_analysis(target.pos):
            return False
        if len(right) >= 2 and right[0].surface == "な" and right[1].pos[:1] == ("名詞",):
            # A bare verb-to-noun boundary can hide another construction, as
            # in 見るかってなもん.  The na-adjective reading needs its own
            # phrase boundary before な can decide the entry.
            return not (left and left[-1].pos[:1] == ("動詞",))
        if not right or right[0].surface != "だ" or not right[0].pos or right[0].pos[0] != "助動詞":
            return False
        if not any(token.pos and token.pos[0] == "動詞" for token in left):
            return False
        nominalized_clause = (len(left) >= 2 and left[-2].surface == "の" and left[-1].surface == "は"
                              and any(token.pos and token.pos[0] == "動詞" for token in left[:-2]))
        contracted_clause = (left[-1].surface in {"ちゃ", "て", "で"}
                             and any(token.pos and token.pos[0] == "動詞" for token in left[:-1]))
        return nominalized_clause or contracted_clause

    @staticmethod
    def _has_adjectival_token_analysis(pos):
        return bool(pos) and (pos[0] in {"形容詞", "形状詞"}
                              or pos[0] == "名詞" and "形状詞可能" in pos)

    def _is_place_object_context(self, left, right):
        if not right or right[0].surface != "を":
            return False
        following = right[1:]
        if not following:
            return False
        first = following[0]
        glosses = self._glosses(first.lemma or first.base_form)
        if first.pos and first.pos[0] == "動詞" and any("visit" in gloss.lower() for gloss in glosses):
            return self._has_locative_modifier(left)
        return (len(following) > 1 and any("explor" in gloss.lower() for gloss in glosses)
                and following[1].surface == "する")

    def _has_locative_modifier(self, left):
        if len(left) < 2 or left[-1].surface != "の":
            return False
        glosses = self._glosses(left[-2].lemma or left[-2].base_form)
        return self._has_place_gloss(glosses)

    @staticmethod
    def _adjectival_match(match):
        senses = tuple(sense for sense in match.senses if sense.qualifiers
                       and any(tag.lower().startswith(ADJECTIVAL_SENSE_PREFIXES)
                               for tag in sense.qualifiers[0]))
        return replace(match, senses=senses) if senses else None

    @staticmethod
    def _place_match(match):
        senses = tuple(sense for sense in match.senses if sense.qualifiers
                       and any(tag.lower().startswith("noun") for tag in sense.qualifiers[0])
                       and any(DirectResolver._has_place_gloss((gloss,)) for gloss in sense.glosses))
        return replace(match, senses=senses) if senses else None

    @staticmethod
    def _has_place_gloss(glosses):
        return any(any(term in gloss.lower() for term in PLACE_GLOSS_TERMS) for gloss in glosses)

    def _glosses(self, word):
        return [gloss for entry in self.dictionary.lookup_word(word)
                for sense in entry.get("senses", ()) for gloss in sense.get("gloss", ())]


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
        self.text = sentence.text
        cursor = 0
        self.tokens = []
        self.spans = []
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
                self.spans.append((start, end))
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

    def window(self, span, components, before, after):
        if self.origin is None or not span or len(components) != 1:
            return None
        start = self.starts.get(span[0], -1)
        end = self.ends.get(span[1], -1)
        if start < 0 or end != start + 1 or self.tokens[start].surface != components[0].surface:
            return None
        left = tuple(self.tokens[max(0, start - before):start])
        right = tuple(self.tokens[end:min(len(self.tokens), end + after)])
        return left, right

    def larger_dictionary_span_exclusion_reason(self, span, components, dictionary):
        """Return a reason when exact source evidence embeds a short kana token."""
        if not span or len(components) != 1 or len(components[0].surface) > 2:
            return None
        start = self.starts.get(span[0], -1)
        end = self.ends.get(span[1], -1)
        if start < 0 or end != start + 1:
            return None

        lexical_pos = {"名詞", "形状詞", "副詞", "助動詞", "接頭辞", "接尾辞"}
        first_min = max(0, start - 2)
        last_max = min(len(self.tokens), end + 2)
        for first in range(first_min, start + 1):
            for last in range(end, last_max + 1):
                if first == start and last == end:
                    continue
                tokens = self.tokens[first:last]
                source_start, _ = self.spans[first]
                _, source_end = self.spans[last - 1]
                surface = self.text[source_start:source_end]
                if (len(surface) <= len(components[0].surface)
                        or surface != "".join(token.surface for token in tokens)
                        or KANA_RE.fullmatch(surface) is None):
                    continue

                variant_reading = ATTESTED_KANA_SPAN_VARIANTS.get(surface)
                if variant_reading and any(
                    applicable_senses(entry, None, variant_reading, ("名詞",))[0]
                    for entry in dictionary.lookup_word(variant_reading)
                ):
                    return "attested_lexical_variant_span"

                if any(not token.pos or token.pos[0] not in lexical_pos for token in tokens):
                    continue
                readings = "".join(kata_to_hira(token.reading) for token in tokens)
                if not readings:
                    continue
                if any(
                    has_only_noun_senses(entry)
                    and any(kata_to_hira(reading["form"]) == readings
                            for reading in entry.get("reading", ()))
                    for entry in dictionary.lookup_word(surface)
                ):
                    return "embedded_dictionary_span"
        return None

    @staticmethod
    def normalized_window(tokens):
        if any(not token.pos or token.pos[0] in {"補助記号", "記号", "空白"} for token in tokens):
            return None
        if not any(token.pos[0] in CONTENT_POS for token in tokens):
            return None
        return tuple((normalize("NFC", token.surface), token.pos[0]) for token in tokens)
