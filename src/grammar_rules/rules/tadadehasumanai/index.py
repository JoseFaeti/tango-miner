"""ただでは済まない: not get away without consequences."""

from src.grammar_rules.base import GrammarRule
from src.grammar_rules.helpers import adjacent, negative_suffix_end, polite_suffix_end


def _auxiliary_negative_end(tokens, index):
    if index < len(tokens):
        return negative_suffix_end(tokens, index, pos='助動詞', conditional=True)
    return None


def _include_darou(tokens, end):
    next_index = end + 1
    if (next_index < len(tokens) and adjacent(tokens[end], tokens[next_index])
            and tokens[next_index]['surface'] in ('だろう', 'でしょう')
            and tokens[next_index]['lemma'] in ('だ', 'です')
            and tokens[next_index]['pos'][:1] == ['助動詞']):
        return next_index
    return end


def _mai_after(tokens, index):
    next_index = index + 1
    if (next_index < len(tokens) and adjacent(tokens[index], tokens[next_index])
            and tokens[next_index]['surface'] == 'まい'
            and tokens[next_index]['lemma'] == 'まい'
            and tokens[next_index]['pos'][:1] == ['助動詞']):
        return next_index
    return None


def _sumu_end(tokens, index):
    verb = tokens[index]
    if (verb['lemma'] not in ('済む', 'すむ') or verb['pos'][:1] != ['動詞']):
        return None

    surface = verb['surface']
    if surface in ('済ま', 'すま'):
        end = _auxiliary_negative_end(tokens, index + 1)
        return _include_darou(tokens, end) if end is not None else None
    if surface in ('済み', 'すみ') and index + 1 < len(tokens):
        return polite_suffix_end(tokens, index + 1, forms=('negative',))
    if surface in ('済む', 'すむ'):
        return _mai_after(tokens, index)
    if surface in ('済ん', 'すん'):
        de_index, aspect_index = index + 1, index + 2
        if (de_index < len(tokens) and aspect_index < len(tokens)
                and tokens[de_index]['surface'] == 'で'
                and tokens[de_index]['pos'][:1] == ['助詞']
                and adjacent(verb, tokens[de_index])
                and adjacent(tokens[de_index], tokens[aspect_index])
                and tokens[aspect_index]['lemma'] in ('おる', 'いる')
                and tokens[aspect_index]['surface'] in ('おる', 'いる')
                and tokens[aspect_index]['pos'][:1] == ['動詞']):
            return _mai_after(tokens, aspect_index)
    return None


def _sumasare_negative_end(tokens, index):
    verb = tokens[index]
    if (verb['lemma'] not in ('済ます', 'すます')
            or verb['surface'] not in ('済まさ', 'すまさ')
            or verb['pos'][:1] != ['動詞']):
        return None
    passive_index = index + 1
    if (passive_index >= len(tokens)
            or tokens[passive_index]['lemma'] != 'れる'
            or tokens[passive_index]['surface'] != 'れ'
            or tokens[passive_index]['pos'][:1] != ['助動詞']
            or not adjacent(verb, tokens[passive_index])):
        return None
    end = _auxiliary_negative_end(tokens, passive_index + 1)
    return _include_darou(tokens, end) if end is not None else None


def _predicate_end(tokens, index):
    return _sumu_end(tokens, index) or _sumasare_negative_end(tokens, index)


def match_tadadehasumanai(tokens):
    for index in range(len(tokens) - 3):
        tada, de, wa = tokens[index:index + 3]
        if (tada['surface'] != 'ただ' or tada['lemma'] != 'ただ'
                or de['surface'] != 'で' or de['pos'][:1] != ['助詞']
                or wa['surface'] != 'は' or wa['pos'][:1] != ['助詞']
                or not adjacent(tada, de) or not adjacent(de, wa)):
            continue
        predicate_index = index + 3
        if predicate_index >= len(tokens) or not adjacent(wa, tokens[predicate_index]):
            continue
        end = _predicate_end(tokens, predicate_index)
        if end is not None:
            yield tada['span'][0], tokens[end]['span'][1]


RULE = GrammarRule(
    id='tadadehasumanai',
    expression='ただでは済まない',
    reading='ただではすまない',
    meaning='having serious consequences; costing dearly; cannot get away with it; will not go unpunished',
    match=match_tadadehasumanai,
    order=1,
)
RULES = (RULE,)
