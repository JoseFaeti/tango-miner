"""Dictionary eligibility and token utilities for lexical merging."""

from src.JMDict import has_only_noun_senses, should_skip_short_kana_noun

MERGE_BOUNDARY_RULES = {
    "desu_kitto_boundary",
    "kara_sa_boundary",
    "mi_kawashi_no_boundary",
    "aitsume_boundary",
}

LEXICAL_NOUN_COMPONENT_POS = {"名詞", "形状詞", "副詞"}

USEFUL_KANA_ONLY_POS = [
    "expression",
    "adverb (fukushi)",
    "conjunction",
    "interjection",
    "pronoun",
    "pre-noun adjectival",
]

def _get_field(obj, field: str, default=None):
    if isinstance(obj, dict):
        return obj.get(field, default)
    return getattr(obj, field, default)

def _has_useful_kana_only_sense(definitions: list) -> bool:
    for definition in definitions:
        for sense in _get_field(definition, "senses", []):
            pos = _get_field(sense, "pos", [])
            if isinstance(pos, str):
                pos = [pos]
            if any(
                target in part.lower()
                for part in pos
                for target in USEFUL_KANA_ONLY_POS
            ):
                return True
    return False

def _is_prefixed_kana_noun(token_list: list[dict], definitions: list) -> bool:
    """Recognize a lexical kana noun split after a Sudachi prefix."""
    if len(token_list) < 2 or token_list[0]["pos"][0] != "接頭辞":
        return False

    for definition in definitions:
        for sense in _get_field(definition, "senses", []):
            pos = _get_field(sense, "pos", [])
            if isinstance(pos, str):
                pos = [pos]
            if any(part.lower().startswith("noun") for part in pos):
                return True
    return False

def _is_split_kana_noun(tokens: list[dict], definitions: list) -> bool:
    """Recover a noun split into unchanged noun and noun-suffix surfaces."""
    if len(tokens) != 2:
        return False
    first, second = tokens
    surface = first["surface"] + second["surface"]
    if (len(surface) < 3 or not all("ぁ" <= char <= "ん" for char in surface)
            or first["pos"][0] != "名詞" or first["pos"][1] != "普通名詞"
            or tuple(second["pos"][:2]) != ("接尾辞", "名詞的")
            or any(token["surface"] != token["lemma"] for token in tokens)):
        return False
    return any(
        part.lower().startswith("noun")
        for definition in definitions
        for sense in _get_field(definition, "senses", [])
        for part in _get_field(sense, "pos", [])
    )


def _complete_kana_noun_entry_with_short_fragment(
    tokens: list[dict], definitions: list, jmdict,
) -> dict | None:
    """Find a noun-only entry for an exact, morphologically lexical kana span."""
    if len(tokens) < 2 or not definitions:
        return None
    surface = "".join(token["surface"] for token in tokens)
    if (not all("ぁ" <= char <= "ん" or "ァ" <= char <= "ン" or char == "ー"
                for char in surface)
            or any(token["surface"] != token["lemma"] or token.get("grammar_reserved")
                   or token.get("analysis_rule") in MERGE_BOUNDARY_RULES
                   for token in tokens)):
        return None

    for position, token in enumerate(tokens):
        pos = token.get("pos", ())
        if not pos or not (
            pos[0] in LEXICAL_NOUN_COMPONENT_POS
            or (position == 0 and pos[0] == "接頭辞")
            or (position == len(tokens) - 1 and tuple(pos[:2]) == ("接尾辞", "名詞的"))
        ):
            return None

    noun_entries = [entry for entry in definitions if has_only_noun_senses(entry)]
    if not noun_entries:
        return None

    for token in tokens:
        fragment = token["surface"]
        if token["pos"][0] != "名詞" or len(fragment) > 2:
            continue
        if any(should_skip_short_kana_noun(fragment, entry)
               for entry in jmdict.lookup_word(fragment)):
            return noun_entries[0]
    return None


def _overlaps_complete_kana_noun(
    tokens: list[dict], start: int, end: int, max_end: int, jmdict,
) -> bool:
    """Keep a shorter dictionary phrase from swallowing a longer noun span."""
    for compound_start in range(start + 1, end):
        for compound_end in range(end + 1, max_end + 1):
            parts = tokens[compound_start:compound_end]
            if any(token.get("grammar_reserved")
                   or token.get("analysis_rule") in MERGE_BOUNDARY_RULES
                   for token in parts):
                break
            surface = "".join(token["surface"] for token in parts)
            if _complete_kana_noun_entry_with_short_fragment(
                    parts, jmdict.lookup_word(surface), jmdict):
                return True
    return False

def _is_contracted_kana_verb(tokens: list[dict], entry) -> bool:
    """Keep an attested abbreviated verb split into a verb and auxiliary."""
    if len(tokens) != 2 or not isinstance(entry, dict):
        return False
    verb, auxiliary = tokens
    if (verb['pos'][:1] not in (('動詞',), ['動詞'])
            or auxiliary['pos'][:1] not in (('助動詞',), ['助動詞'])
            or auxiliary['lemma'] not in {'とく', 'どく', 'ちゃう', 'じゃう', 'てる', 'でる'}
            or auxiliary['surface'] != auxiliary['lemma']):
        return False
    return any('abbreviation' in sense.get('misc', [])
               and any('verb' in tag.lower() and not tag.lower().startswith('adverb')
                       for tag in sense.get('pos', []))
               for sense in entry.get('senses', []))


def _is_noun_arige(tokens: list[dict], definitions: list) -> bool:
    """Recognize a dictionary adjectival noun split before ありげ."""
    if (len(tokens) != 3 or tuple(tokens[0]['pos'][:2]) != ('名詞', '普通名詞')
            or tokens[0]['surface'] != tokens[0]['lemma']
            or tokens[1]['surface'] != 'あり' or tokens[1]['lemma'] != 'ある'
            or tokens[1]['pos'][0] != '動詞'
            or tokens[2]['surface'] != 'げ'
            or tuple(tokens[2]['pos'][:2]) != ('接尾辞', '形状詞的')):
        return False
    return any('adjectival nouns or quasi-adjectives' in pos.lower()
               for entry in definitions for sense in _get_field(entry, 'senses', [])
               for pos in _get_field(sense, 'pos', []))

def has_kanji(text: str) -> bool:
    return any("一" <= char <= "龯" for char in text)


def is_dictionary_expression(entry) -> bool:
    """Return whether a dictionary entry has an expression sense."""
    return isinstance(entry, dict) and any(
        "expression" in tag.lower() for sense in entry.get("senses", [])
        for tag in sense.get("pos", []))
