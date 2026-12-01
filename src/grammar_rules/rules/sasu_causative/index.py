"""Source-aligned colloquial causative さす."""
from itertools import pairwise

from src.grammar_rules.base import GrammarRule
from src.grammar_rules.helpers import adjacent

SASU_CAUSATIVE_EXPRESSION = '〜さす'

RULE = GrammarRule(order=165, id='sasu_causative',
                   expression=SASU_CAUSATIVE_EXPRESSION, reading='さす',
                   meaning='make or let someone do',
                   match=lambda tokens: match_sasu_causative(tokens))


def _is_sasu_suffix(token):
    pos = token['pos']
    if len(pos) < 6:
        return False
    conjugation = pos[5]
    if token['lemma'] == 'さす' and pos[0] == '動詞':
        return ((token['surface'] == 'さす'
                 and conjugation.startswith(('終止形', '連体形')))
                or (token['surface'] == 'さし'
                    and conjugation.startswith('連用形'))
                or (token['surface'] == 'ささ'
                    and conjugation.startswith('未然形')))
    return (token['lemma'] == 'させる' and pos[0] == '助動詞'
            and token['surface'] == 'さし'
            and conjugation.startswith('連用形'))


def _is_verb_stem(token):
    pos = token['pos']
    return (len(pos) >= 6 and pos[0] == '動詞'
            and pos[5].startswith(('未然形', '連用形')))


def _is_suru_compatible_noun(token):
    pos = token['pos']
    return (len(pos) >= 3 and pos[0] == '名詞'
            and pos[2] in ('サ変可能', 'サ変形状詞可能'))


def _has_suru_noun_context(tokens, index):
    suffix = tokens[index]
    if index and _is_suru_compatible_noun(tokens[index - 1]):
        return adjacent(tokens[index - 1], suffix)

    if (index >= 2 and tokens[index - 1]['pos'][:1] == ['助詞']
            and tokens[index - 1]['surface'] in ('くらい', 'ぐらい')
            and _is_suru_compatible_noun(tokens[index - 2])
            and adjacent(tokens[index - 2], tokens[index - 1])
            and adjacent(tokens[index - 1], suffix)):
        return True

    # Dialogue punctuation can split びっくり, as in the corpus example
    # びっ…くりさすな. Keep this recovery exact and token-boundary based.
    if index >= 3:
        prefix = tokens[index - 3:index]
        if ([token['surface'] for token in prefix] == ['びっ', '…', 'くり']
                and [token['pos'][:1] for token in prefix]
                == [['副詞'], ['補助記号'], ['名詞']]
                and all(adjacent(first, second)
                        for first, second in pairwise(prefix))
                and adjacent(prefix[-1], suffix)):
            return True
    return False


def match_sasu_causative(tokens):
    """Yield the suffix span when adjacent morphology supports causative さす."""
    for index, suffix in enumerate(tokens):
        if not _is_sasu_suffix(suffix):
            continue
        if ((index and _is_verb_stem(tokens[index - 1])
             and adjacent(tokens[index - 1], suffix))
                or _has_suru_noun_context(tokens, index)):
            yield suffix['span'][0], suffix['span'][1]


RULES = (RULE,)
