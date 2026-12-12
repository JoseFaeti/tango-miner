"""Concessive volitional verb followed by が or と."""
from src.grammar_rules.base import GrammarRule
from src.grammar_rules.helpers import adjacent
from src.grammar_rules.rules.yougamaiga.index import match_paired_alternatives


def _is_negative_adjective(token):
    negative_forms = ('ない', '無い', 'ねぇ', 'ねえ', 'ねー')
    return (token['pos'][:1] == ['形容詞']
            and (token['lemma'] in negative_forms or token['surface'] in negative_forms))


def match_youga_youto(tokens):
    pairs = [span for particle in ('が', 'と')
             for span in match_paired_alternatives(tokens, particle)]
    for i, verb in enumerate(tokens):
        # Sudachi may tag しよう as a noun after an object particle.
        object_shiyou = (
            verb['surface'] == 'しよう' and verb['pos'][:1] == ['名詞']
            and i > 0 and tokens[i - 1]['surface'] == 'を'
            and tokens[i - 1]['pos'][:1] == ['助詞']
            and adjacent(tokens[i - 1], verb)
        )
        if not object_shiyou and (verb['pos'][:1] != ['動詞'] or len(verb['pos']) < 6):
            continue
        end = i
        if not object_shiyou and not verb['pos'][5].startswith('意志推量形'):
            if (not verb['pos'][5].startswith(('連用形', '未然形'))
                    or i + 1 >= len(tokens) or not adjacent(verb, tokens[i + 1])
                    or tokens[i + 1]['surface'] != 'よう'
                    or tokens[i + 1]['lemma'] != 'よう'):
                continue
            you = tokens[i + 1]
            if not (you['pos'][:1] == ['助動詞'] or
                    (you['pos'][:1] == ['接尾辞'] and verb['lemma'] == 'する'
                     and verb['surface'] == 'し' and verb['pos'][5].startswith('連用形'))):
                continue
            end += 1
        if end + 1 >= len(tokens):
            continue
        particle = tokens[end + 1]
        particle_pos = particle['pos'][:2]
        connective_particle = particle_pos == ['助詞', '接続助詞']
        case_particle = particle_pos == ['助詞', '格助詞']
        valid_particle_pos = (
            connective_particle
            or (case_particle and particle['surface'] == 'と')
            or (case_particle and particle['surface'] == 'が')
        )
        if (particle['surface'] not in ('が', 'と') or not valid_particle_pos
                or not adjacent(tokens[end], particle)):
            continue
        # A negative adjective immediately after が forms 〜ようがない, not
        # the concessive construction (including colloquial ねぇ spellings).
        if (particle['surface'] == 'が' and case_particle and end + 2 < len(tokens)
                and adjacent(particle, tokens[end + 2])
                and _is_negative_adjective(tokens[end + 2])):
            continue
        # A volitional homophone can be selected in an unpunctuated noun list
        # after a prohibitive clause; the following 格助詞と then joins nouns.
        if (particle['surface'] == 'と' and particle_pos == ['助詞', '格助詞']
                and i > 0 and end + 2 < len(tokens)
                and tokens[i - 1]['surface'] == 'なかれ'
                and adjacent(tokens[i - 1], verb)
                and adjacent(particle, tokens[end + 2])
                and tokens[end + 2]['pos'][:1] == ['名詞']):
            continue
        if particle['surface'] == 'と' and end + 2 < len(tokens):
            following = tokens[end + 2]
            if (adjacent(particle, following)
                    and following['lemma'] in ('する', '思う', 'おもう')):
                continue
        span = (verb['span'][0], particle['span'][1])
        if not any(a <= span[0] and span[1] <= b for a, b in pairs):
            yield span


RULE = GrammarRule(id='youga_youto', expression='〜ようが / 〜ようと',
                   reading='ようが / ようと', meaning='even if; regardless of whether',
                   match=match_youga_youto)
RULES = (RULE,)
