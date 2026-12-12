"""Recognize the fixed idiom だだをこねる and its inflected forms."""

from src.grammar_rules.base import GrammarRule
from src.grammar_rules.helpers import (
    adjacent,
    negative_predicate_end,
    next_matches,
    positive_verb_end,
)

DADA_O_KONERU_EXPRESSION = "だだをこねる"
DADA_FORMS = ("だだ", "駄々")
VERB_LEMMAS = ("こねる", "捏ねる")
VERB_STEMS = ("こね", "捏ね")


def match_dada_o_koneru(tokens):
    for i in range(len(tokens) - 2):
        noun, particle, verb = tokens[i : i + 3]
        if (
            noun["surface"] not in DADA_FORMS
            or noun["pos"][:1] != ["名詞"]
            or particle["surface"] != "を"
            or particle["pos"][:1] != ["助詞"]
            or verb["lemma"] not in VERB_LEMMAS
            or verb["pos"][:1] != ["動詞"]
            or not adjacent(noun, particle)
            or not adjacent(particle, verb)
        ):
            continue

        lemma = verb["lemma"]
        end = positive_verb_end(
            tokens,
            i + 2,
            lemma=lemma,
            base_forms=(lemma,),
            past_stems=VERB_STEMS,
            polite_stems=VERB_STEMS,
            te_stems=VERB_STEMS,
            conditional_stems=("こねれ", "捏ねれ"),
        )
        if end is None:
            end = negative_predicate_end(
                tokens,
                i + 2,
                polite_lemma=lemma,
                polite_stems=VERB_STEMS,
                plain_lemma=lemma,
                plain_stems=VERB_STEMS,
            )
        if (
            end is None
            and verb["surface"] in VERB_STEMS
            and next_matches(tokens, i + 2, "おる", "動詞")
        ):
            end = positive_verb_end(
                tokens,
                i + 3,
                lemma="おる",
                base_forms=("おる",),
                past_stems=("おっ",),
                polite_stems=("おり",),
                te_stems=("おっ", "おり"),
                conditional_stems=("おれ",),
            )
        if end is not None:
            yield noun["span"][0], tokens[end]["span"][1]


RULE = GrammarRule(
    id="dada_o_koneru",
    expression=DADA_O_KONERU_EXPRESSION,
    reading="だだをこねる",
    meaning="throw a tantrum; act stubbornly or childishly",
    match=match_dada_o_koneru,
)

RULES = (RULE,)
