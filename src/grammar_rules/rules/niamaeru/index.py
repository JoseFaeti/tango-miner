"""Noun or pronoun + に甘える: presume on or rely on someone's kindness."""

from src.grammar_rules.base import GrammarRule
from src.grammar_rules.helpers import (
    adjacent,
    negative_predicate_end,
    negative_suffix_end,
    next_matches,
    polite_suffix_end,
    positive_verb_end,
)

NIAMAERU_EXPRESSION = "〜に甘える"
VERB_LEMMAS = ("甘える", "あまえる")
VERB_STEMS = ("甘え", "あまえ")


def auxiliary_end(tokens, index, *, lemma, stems, conditional_stems):
    if not 0 < index < len(tokens):
        return None
    auxiliary = tokens[index]
    if (auxiliary["lemma"] != lemma
            or auxiliary["pos"][:1] != ["助動詞"]
            or not adjacent(tokens[index - 1], auxiliary)):
        return None
    end = positive_verb_end(
        tokens,
        index,
        lemma=lemma,
        base_forms=(lemma,),
        past_stems=stems,
        polite_stems=stems,
        conditional_stems=conditional_stems,
        pos="助動詞",
    )
    if end is not None:
        return end
    if auxiliary["surface"] not in stems:
        return None
    if next_matches(tokens, index, "て", "助詞", "て"):
        return index
    if next_matches(tokens, index, "ない", "助動詞"):
        return negative_suffix_end(tokens, index + 1, pos="助動詞")
    if next_matches(tokens, index, "ます", "助動詞"):
        return polite_suffix_end(tokens, index + 1, forms=("negative",))
    if next_matches(tokens, index, "た", "助動詞", "たら"):
        return index + 1
    return None


def negative_conditional_end(tokens, index, lemma):
    verb = tokens[index]
    if (verb["lemma"] != lemma or verb["pos"][:1] != ["動詞"]
            or verb["surface"] not in VERB_STEMS
            or not next_matches(tokens, index, "ない", "助動詞")):
        return None
    return negative_suffix_end(tokens, index + 1, pos="助動詞", conditional=True)


def volitional_verb_end(tokens, index, lemma):
    verb = tokens[index]
    if verb["lemma"] != lemma or verb["pos"][:1] != ["動詞"]:
        return None
    if verb["surface"] in ("甘えよう", "あまえよう"):
        return index
    if (verb["surface"] in ("甘えよ", "あまえよ")
            and next_matches(tokens, index, "う", "助動詞", "う")):
        return index + 1
    return None


def match_niamaeru(tokens):
    for i in range(1, len(tokens) - 1):
        noun, ni, verb = tokens[i - 1 : i + 2]
        if (
            noun["pos"][:1] not in (["名詞"], ["代名詞"])
            or ni["surface"] != "に"
            or ni["pos"][:1] != ["助詞"]
            or verb["lemma"] not in VERB_LEMMAS
            or verb["pos"][:1] != ["動詞"]
            or not adjacent(noun, ni)
            or not adjacent(ni, verb)
        ):
            continue

        end = positive_verb_end(
            tokens,
            i + 1,
            lemma=verb["lemma"],
            base_forms=("甘える", "あまえる"),
            past_stems=VERB_STEMS,
            polite_stems=VERB_STEMS,
            te_stems=VERB_STEMS,
            conditional_stems=("甘えれ", "あまえれ"),
        )
        if end is None:
            end = negative_predicate_end(
                tokens,
                i + 1,
                polite_lemma=verb["lemma"],
                polite_stems=VERB_STEMS,
                plain_lemma=verb["lemma"],
                plain_stems=VERB_STEMS,
            )
        if end is None:
            end = negative_conditional_end(tokens, i + 1, verb["lemma"])
        if end is None:
            end = volitional_verb_end(tokens, i + 1, verb["lemma"])
        if (end is None and verb["surface"] in VERB_STEMS
                and next_matches(tokens, i + 1, "ます", "助動詞")):
            end = polite_suffix_end(tokens, i + 2, forms=("volitional",))
        if end is None:
            end = auxiliary_end(
                tokens,
                i + 2,
                lemma="られる",
                stems=("られ",),
                conditional_stems=("られれ",),
            )
        if end is None:
            end = auxiliary_end(
                tokens,
                i + 2,
                lemma="させる",
                stems=("させ",),
                conditional_stems=("させれ",),
            )
        if end is not None:
            yield ni["span"][0], tokens[end]["span"][1]


RULE = GrammarRule(
    id="niamaeru",
    expression=NIAMAERU_EXPRESSION,
    reading="にあまえる",
    meaning="presume on someone's kindness; rely on an offer",
    match=match_niamaeru,
)

RULES = (RULE,)
