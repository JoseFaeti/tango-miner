"""Noun + をもとに: using something as a basis."""
from src.grammar_rules.base import GrammarRule
from src.grammar_rules.helpers import adjacent

OMOTONI_EXPRESSION = '〜をもとに'
RESTORATION_VERB_LEMMAS = {'戻す', '戻せる', 'もどす', 'もどせる'}
NOMINALIZER_SURFACES = {'こと', 'ため', 'もの', 'の', 'よう', 'ところ', 'わけ'}


def _is_restoration_predicate(tokens, ni_index):
    """Detect 元に戻す predicates while preserving a following noun modifier."""
    verb_index = ni_index + 1
    if verb_index >= len(tokens):
        return False
    verb = tokens[verb_index]
    pos = verb.get('pos', ())
    if pos[:1] != ['動詞'] or verb.get('lemma') not in RESTORATION_VERB_LEMMAS:
        return False

    # In 記録を元に戻す方法を考える, 戻す modifies 方法 and the grammar span
    # can attach to the whole action. Do not apply this exception to nominalizers
    # such as こと, where 戻すこと expresses a restoration predicate.
    noun_index = verb_index + 1
    if (len(pos) > 5 and pos[5].startswith('連体形') and noun_index < len(tokens)):
        noun = tokens[noun_index]
        if (noun.get('surface') not in NOMINALIZER_SURFACES
                and noun.get('pos', ())[:1] == ['名詞']
                and adjacent(verb, noun)):
            return False
    return True


def match_omotoni(tokens):
    for i in range(1, len(tokens) - 2):
        noun, wo, moto, ni = tokens[i - 1:i + 3]
        if (noun['pos'][:1] in (['名詞'], ['代名詞'])
                and wo['surface'] == 'を' and wo['pos'][:1] == ['助詞']
                and moto['surface'] in ('もと', '元', '基')
                and moto['pos'][:1] == ['名詞']
                and ni['surface'] == 'に' and ni['pos'][:1] == ['助詞']
                and all(adjacent(a, b) for a, b in zip((noun, wo, moto), (wo, moto, ni)))):
            if _is_restoration_predicate(tokens, i + 2):
                continue
            yield wo['span'][0], ni['span'][1]


RULE = GrammarRule(id='omotoni', expression=OMOTONI_EXPRESSION,
                   reading='をもとに', meaning='based on; using as a basis',
                   match=match_omotoni)
RULES = (RULE,)
