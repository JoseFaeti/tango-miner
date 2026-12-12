"""A verb followed by ことにする, describing a decision."""
KOTO_NI_SURU_GRAMMAR_EXPRESSION = '〜ことにする'
from src.grammar_rules.base import GrammarRule
from src.grammar_rules.helpers import adjacent, next_matches, positive_verb_end


def has_verbal_predicate(tokens, i, *, allow_auxiliary=False):
    predicate, koto = tokens[i - 1:i + 1]
    pos = predicate['pos']
    if not adjacent(predicate, koto) or len(pos) < 6:
        return False
    if pos[:1] == ['動詞'] and pos[5].startswith(('終止形', '連体形')):
        return True
    if (predicate['lemma'] == 'ない' and predicate['surface'] == 'ない'
            and pos[:1] == ['助動詞'] and pos[5].startswith(('終止形', '連体形'))
            and i >= 2 and adjacent(tokens[i - 2], predicate)
            and tokens[i - 2]['pos'][:1] == ['動詞']
            and len(tokens[i - 2]['pos']) >= 6
            and tokens[i - 2]['pos'][5].startswith('未然形')):
        return True
    if not allow_auxiliary:
        return False
    if (predicate['lemma'] in ('れる', 'られる')
            and predicate['surface'] in ('れる', 'られる')
            and pos[:1] == ['助動詞'] and pos[5].startswith('連体形') and i >= 2):
        verb = tokens[i - 2]
        verb_pos = verb['pos']
        if (adjacent(verb, predicate) and verb_pos[:1] == ['動詞']
                and len(verb_pos) >= 6 and verb_pos[5].startswith('未然形')):
            return True
    if (predicate['lemma'] != 'た'
            or predicate['surface'] not in ('た', 'だ')
            or pos[:1] != ['助動詞'] or not pos[5].startswith('連体形')):
        return False

    if i >= 2:
        verb = tokens[i - 2]
        verb_pos = verb['pos']
        if (adjacent(verb, predicate) and verb_pos[:1] == ['動詞']
                and len(verb_pos) >= 6 and verb_pos[5].startswith('連用形')):
            return True
    if i < 3:
        return False
    negative, verb = tokens[i - 2], tokens[i - 3]
    negative_pos, verb_pos = negative['pos'], verb['pos']
    return (negative['surface'] == 'なかっ' and negative['lemma'] == 'ない'
            and negative_pos[:1] == ['助動詞']
            and len(negative_pos) >= 6 and negative_pos[5].startswith('連用形')
            and adjacent(negative, predicate) and verb_pos[:1] == ['動詞']
            and len(verb_pos) >= 6 and verb_pos[5].startswith('未然形')
            and adjacent(verb, negative))


def match_koto_ni_suru(tokens):
    for i in range(1, len(tokens)):
        koto = tokens[i]
        if koto['surface'] not in ('こと', 'ことにする') or not has_verbal_predicate(tokens, i):
            continue
        if koto['surface'] == 'ことにする' and koto['lemma'] == 'ことにする':
            end = i
        elif (koto['surface'] == 'こと' and koto['lemma'] == 'こと'
              and koto['pos'][:1] == ['名詞']
              and next_matches(tokens, i, 'に', '助詞', 'に')
              and next_matches(tokens, i + 1, 'する', '動詞')):
            end = positive_verb_end(tokens, i + 2, lemma='する',
                                    base_forms={'する'}, past_stems={'し'},
                                    polite_stems={'し'})
            if end is None:
                continue
        else:
            continue
        yield koto['span'][0], tokens[end]['span'][1]


RULE = GrammarRule(order=142,
    id='koto_ni_suru', expression=KOTO_NI_SURU_GRAMMAR_EXPRESSION,
    reading='ことにする', meaning='decide to do; make it a rule to do',
    match=match_koto_ni_suru,
)

RULES = (RULE,)
