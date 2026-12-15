"""Protect grammatical boundaries during dictionary merging."""

from src.TokenProvenance import token_components

from .helpers import has_kanji


def _contains_auxiliary_masu_connective(tokens: list[dict]) -> bool:
    """Detect a candidate consisting only of auxiliary ます + connective て."""
    if len(tokens) != 2:
        return False
    auxiliary, particle = tokens
    pos = auxiliary.get('pos', ())
    return (auxiliary.get('lemma') == 'ます' and auxiliary.get('surface') != 'ます'
            and len(pos) > 5 and pos[0] == '助動詞'
            and pos[4].startswith('助動詞-マス')
            and pos[5].startswith('連用形')
            and particle.get('surface') == 'て'
            and tuple(particle.get('pos', ())[:2]) == ('助詞', '接続助詞'))


def _is_miru_desiderative(tokens: list[dict]) -> bool:
    """Keep continuative 見る + たい separate from the adverb みたく."""
    if len(tokens) != 2:
        return False
    miru, tai = tokens
    miru_pos = miru.get('pos', ())
    tai_pos = tai.get('pos', ())
    return (
        miru.get('lemma') in {'みる', '見る'}
        and len(miru_pos) >= 6 and miru_pos[0] == '動詞'
        and miru_pos[5].startswith('連用形')
        and tai.get('surface') == 'たく' and tai.get('lemma') == 'たい'
        and len(tai_pos) >= 6 and tai_pos[0] == '助動詞'
        and tai_pos[5].startswith('連用形')
    )


def _crosses_incompatible_grammar(tokens: list[dict], entry) -> bool:
    """Reject lexical readings contradicted by a clear Sudachi boundary."""
    if _is_miru_desiderative(tokens):
        return True
    if len(tokens) != 2 or not isinstance(entry, dict):
        return False
    first, second = tokens
    senses = entry.get("senses", [])
    tags = [part.lower() for sense in senses for part in sense.get("pos", [])]
    if not tags:
        return False

    # Negative auxiliary + connective particle is not a lexical conjunction.
    # Entries with an auxiliary/expression sense (e.g. ないで) remain eligible.
    if ((first["pos"][0] == "助動詞"
         or (first["pos"][0] == "形容詞" and first["lemma"] == "ない"))
            and second["pos"][0] == "助詞"
            and all(tag == "conjunction" for tag in tags)):
        return True

    # A noun followed by the inflected stem of する is not a noun or
    # adverb formed by joining the two surfaces (こと + し != ことし).
    return bool(
        first["pos"][0] == "名詞" and second["pos"][0] == "動詞"
        and second["lemma"] == "する" and second["surface"] != "する"
        and all(tag.startswith(("noun", "adverb")) for tag in tags)
        and not any("verb" in tag and not tag.startswith("adverb") or "expression" in tag
                    for tag in tags)
    )


def _is_inflected_verb_homograph(tokens, start, end, entries, dictionary=None) -> bool:
    """Keep a verb て/で-form from being replaced by an unsupported exact match."""
    if end - start != 2 or not entries:
        return False
    verb, connective = tokens[start:end]
    if (verb['pos'][0] != '動詞' or len(verb['pos']) < 6
            or verb['surface'] == verb['lemma']
            or not verb['pos'][5].startswith('連用形')
            or connective['surface'] not in {'て', 'で'}
            or tuple(connective['pos'][:2]) != ('助詞', '接続助詞')):
        return False

    source_reading = ''.join(token.get('surface_reading', '') for token in (verb, connective))
    if not source_reading:
        return False

    has_classified_entry = False
    has_supported_verb = False
    has_reading_match = False
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        tags = [tag.lower() for sense in entry.get('senses', []) for tag in sense.get('pos', [])]
        if not tags:
            continue
        has_classified_entry = True
        has_verb_sense = any(
            'verb' in tag and not tag.startswith(('adverb', 'noun', 'auxiliary'))
            for tag in tags
        )
        forms = {item.get('form') for item in entry.get('kanji', []) + entry.get('reading', [])}
        if has_verb_sense and verb['lemma'] in forms:
            has_supported_verb = True
        if source_reading in {item.get('form') for item in entry.get('reading', [])}:
            has_reading_match = True

    contextual_adverb = _has_contextual_adverb_support(tokens, start, end)
    case_marked_object = _has_case_marked_object(tokens, start)
    if has_supported_verb and not (has_reading_match and contextual_adverb):
        return True
    if case_marked_object and has_classified_entry and not has_reading_match:
        return True
    if not has_classified_entry or has_reading_match:
        return False
    return not (contextual_adverb and not _source_verb_is_transitive(verb, dictionary))


def _has_case_marked_object(tokens, start) -> bool:
    previous = tokens[start - 1] if start else None
    return bool(previous is not None and previous['surface'] == 'を'
                and tuple(previous['pos'][:2]) == ('助詞', '格助詞'))


def _source_verb_is_transitive(verb, dictionary) -> bool:
    """Use a matching base-verb entry as extra evidence for omitted objects."""
    lookup = getattr(dictionary, 'lookup_word', None)
    if lookup is None:
        return False
    lemma_reading = verb.get('reading')
    for entry in lookup(verb['lemma']):
        if not isinstance(entry, dict):
            continue
        if (lemma_reading and not any(reading.get('form') == lemma_reading
                                      for reading in entry.get('reading', []))):
            continue
        if any(tag.lower().startswith('transitive verb')
               for sense in entry.get('senses', []) for tag in sense.get('pos', [])):
            return True
    return False


def _has_contextual_adverb_support(tokens, start, end) -> bool:
    """Keep a non-verb match when clause context supports an adverb reading."""
    if _has_case_marked_object(tokens, start):
        return False

    previous = tokens[start - 1] if start else None

    left_context = (
        previous is None
        or previous['pos'][0] in {'補助記号', '記号', '接続詞'}
        or (previous['surface'] in {'は', 'が', 'も'}
            and previous['pos'][0] == '助詞')
    )
    if not left_context:
        return False

    for following in tokens[end:min(len(tokens), end + 5)]:
        if following['pos'][0] in {'補助記号', '記号'}:
            break
        if following['pos'][0] in {'動詞', '形容詞', '形状詞'}:
            return True
    return False


def _is_past_predicate_misread_as_expression(tokens, start, end, entry):
    """Keep verb evidence when a past form only resembles an interjection."""
    if end - start != 2 or not isinstance(entry, dict):
        return False
    verb, past = tokens[start:end]
    if (verb['pos'][0] != '動詞' or past['pos'][0] != '助動詞'
            or past['lemma'] != 'た' or verb['surface'] == verb['lemma']):
        return False
    tags = [tag.lower() for sense in entry.get('senses', []) for tag in sense.get('pos', [])]
    if (not tags or not any(tag.startswith('interjection') for tag in tags)
            or any(not (tag.startswith(('interjection', 'expression', 'noun or verb acting prenominally'))) for tag in tags)):
        return False
    # A prenominal entry can describe a person, but a case-marked subject,
    # verbal noun, or following grammatical noun supports a past predicate.
    if (any('prenominally' in tag for tag in tags) and end < len(tokens)
            and tokens[end]['pos'][0] == '名詞'):
        following = tokens[end]
        previous = tokens[start - 1] if start else None
        case_subject = (previous and previous['surface'] in {'が', 'を'}
                        and previous['pos'][0] == '助詞')
        verbal_noun = (previous and previous['pos'][0] == '名詞'
                       and len(previous['pos']) > 2 and 'サ変' in previous['pos'][2])
        grammatical_noun = following['lemma'] in {'とき', '時', '気', 'わけ', '訳'}
        # A locative に before できた describes something formed at that
        # location, rather than the fine-character modifier できた人.
        locative_dekiru = (verb['lemma'] in {'できる', '出来る'} and previous
                           and previous['surface'] == 'に' and tuple(previous['pos'][:2]) == ('助詞', '格助詞')
                           and start >= 2 and tokens[start - 2]['pos'][0] in {'名詞', '代名詞'})
        return bool(case_subject or verbal_noun or grammatical_noun or locative_dekiru)
    # An isolated utterance can genuinely be an interjection (来た！).
    at_start = start == 0 or tokens[start - 1]['pos'][0] == '補助記号'
    at_end = end == len(tokens) or tokens[end]['pos'][0] == '補助記号'
    # Utterance-initial interjections can carry a final particle before a pause:
    # 参ったな、... . Do not treat a following relative clause as an utterance.
    if (verb['lemma'] in {'参る', 'まいる'} and at_start and end < len(tokens) and tokens[end]['surface'] in {'な', 'ね', 'よ'}
            and tuple(tokens[end]['pos'][:2]) == ('助詞', '終助詞')
            and (end + 1 == len(tokens) or tokens[end + 1]['pos'][0] == '補助記号')):
        return False
    return not (at_start and at_end)

def _is_particle_boundary_misread(tokens, start, end):
    """Keep source-supported case particles distinct from similar expressions."""
    if end - start < 2:
        return False
    first, second = tokens[end - 2:end]
    # The dedicated rule owns 〜につき, including dictionary 一人につき.
    # Literal verb continuations must also retain their original components.
    if (first['surface'] == 'に' and tuple(first['pos'][:2]) == ('助詞', '格助詞')
            and (second['surface'], second['lemma']) in (('つき', 'つく'), ('付き', '付く'))
            and second['pos'][0] == '動詞'):
        return True
    if end - start != 2:
        return False
    first, second = tokens[start:end]
    if (first['surface'] == 'から' and tuple(first['pos'][:2]) == ('助詞', '格助詞')
            and second['surface'] == 'は' and second['pos'][0] == '助詞'):
        return True
    # A book can specify a method or contain a named place.
    if (first['surface'] == first['lemma'] == '本'
            and first['pos'][0] == '名詞' and second['surface'] == 'の'
            and tuple(second['pos'][:2]) == ('助詞', '格助詞')
            and end < len(tokens)):
        following = tokens[end]
        if ((following['lemma'] == '通り' and following['pos'][0] == '名詞')
                or tuple(following['pos'][:2]) == ('名詞', '固有名詞')):
            return True
    # A past relative clause before ときより supplies a comparative time anchor.
    return (first['surface'] == 'とき' and second['surface'] == 'より'
            and first['pos'][0] == '名詞' and second['pos'][0] == '助詞'
            and start > 0 and tokens[start - 1]['lemma'] == 'た'
            and tokens[start - 1]['pos'][0] == '助動詞')


def _is_interrogative_ni_before_naru(tokens, start, end):
    """Keep interrogative いつ + case に separate before any form of なる."""
    if end - start != 2 or end >= len(tokens):
        return False
    interrogative, particle = tokens[start:end]
    following = tokens[end]
    return (
        interrogative.get('lemma') == 'いつ'
        and interrogative.get('pos', (None,))[0] == '代名詞'
        and particle.get('surface') == 'に'
        and tuple(particle.get('pos', ())[:2]) == ('助詞', '格助詞')
        and following.get('lemma') == 'なる'
        and following.get('pos', (None,))[0] == '動詞'
    )


def _is_naru_dake_verb_particle(tokens, start, end):
    """Keep compositional verb なる + particle だけ separate from the adverb."""
    if end - start != 2:
        return False
    verb, particle = tokens[start:end]
    if (verb.get('surface') != 'なる' or verb.get('lemma') != 'なる'
            or verb.get('pos', (None,))[0] != '動詞'
            or particle.get('surface') != 'だけ'
            or tuple(particle.get('pos', ())[:2]) != ('助詞', '副助詞')):
        return False

    previous_index = start - 1
    while previous_index >= 0:
        candidate = tokens[previous_index]
        candidate_pos = candidate.get('pos', ())
        if ((candidate_pos and candidate_pos[0] == '空白')
                or (candidate.get('surface') and candidate['surface'].isspace())):
            previous_index -= 1
            continue
        break
    previous = tokens[previous_index] if previous_index >= 0 else None
    previous_pos = previous.get('pos', ()) if previous else ()
    if (previous_pos and previous_pos[0] == '形容詞' and len(previous_pos) > 5
            and previous_pos[5].startswith('連用形')):
        return True

    if previous is None or previous.get('surface') != 'に':
        return False
    marker_pos = previous_pos
    has_ni_marker = (
        (marker_pos and marker_pos[0] == '助動詞' and previous.get('lemma') == 'だ')
        or tuple(marker_pos[:2]) == ('助詞', '格助詞')
    )
    if not has_ni_marker:
        return False

    complement_index = previous_index - 1
    while complement_index >= 0:
        candidate = tokens[complement_index]
        candidate_pos = candidate.get('pos', ())
        if ((candidate_pos and candidate_pos[0] == '空白')
                or (candidate.get('surface') and candidate['surface'].isspace())):
            complement_index -= 1
            continue
        break
    if complement_index < 0:
        return False
    complement = tokens[complement_index]
    complement_pos = complement.get('pos', ())
    has_lexical_complement = bool(
        complement_pos and complement_pos[0] in {'名詞', '形状詞', '形容詞', '接尾辞', '副詞'}
    )
    return has_lexical_complement


def _is_inflection_misread_as_noun(tokens, start, end, entry):
    """Keep a verb and passive auxiliary when a following inflection confirms it."""
    if end - start != 2 or end >= len(tokens) or not isinstance(entry, dict):
        return False
    verb, auxiliary = tokens[start:end]
    following = tokens[end]
    tags = [tag.lower() for sense in entry.get('senses', []) for tag in sense.get('pos', [])]
    return (bool(tags) and all(tag.startswith('noun') for tag in tags)
            and verb['pos'][0] == '動詞' and len(verb['pos']) > 5
            and verb['pos'][5].startswith('未然形')
            and auxiliary['pos'][0] == '助動詞' and auxiliary['lemma'] in {'れる', 'られる'}
            and following['lemma'] in {'た', 'て'}
            and following['pos'][0] in {'助動詞', '助詞'})

def _is_auxiliary_oru_misread(tokens, start, end):
    """A continuative verb followed by non-independent おる is not 追手."""
    if start == 0 or end - start != 2:
        return False
    previous = tokens[start - 1]
    verb, particle = tokens[start:end]
    auxiliary = (verb['lemma'] == 'おる' and tuple(verb['pos'][:2]) == ('動詞', '非自立可能')
                 and particle['surface'] == 'て' and particle['pos'][0] == '助詞')
    if not auxiliary:
        return False

    def continuative(token):
        return (token['pos'][0] == '動詞' and len(token['pos']) > 5
                and token['pos'][5].startswith('連用形'))

    if continuative(previous):
        return True
    # A connective て/で can separate the lexical verb from auxiliary おる.
    return (start >= 2 and previous['surface'] in {'て', 'で'}
            and tuple(previous['pos'][:2]) == ('助詞', '接続助詞')
            and continuative(tokens[start - 2]))

def _is_kigakawatta_predicate(tokens: list[dict], start: int, end: int) -> bool:
    """Keep the past verb in a clearly delimited 気が変わった predicate."""
    if start < 2 or end - start != 2:
        return False
    prefix = tokens[start - 2:start]
    verb, auxiliary = tokens[start:end]
    if ([(t['surface'], t['lemma']) for t in prefix] != [('気', '気'), ('が', 'が')]
            or verb['surface'] != '変わっ' or verb['lemma'] != '変わる'
            or verb['pos'][0] != '動詞' or auxiliary['surface'] != 'た'
            or auxiliary['lemma'] != 'た' or auxiliary['pos'][0] != '助動詞'):
        return False
    if end == len(tokens):
        return True
    following = tokens[end]
    return (following['pos'][0] in {'補助記号', '記号'}
            or (following['surface'] in {'か', 'ん'} and following['pos'][0] == '助詞'))

def _is_prenominal_entry_in_past_predicate(tokens: list[dict], start: int, end: int, entry) -> bool:
    """Avoid mistaking a delimited past verb for a prenominal-only entry."""
    if end - start != 2 or end >= len(tokens) or not isinstance(entry, dict):
        return False
    verb, past = tokens[start:end]
    following = tokens[end]
    tags = [tag.lower() for sense in entry.get('senses', []) for tag in sense.get('pos', [])]
    if (not tags or any(tag != 'noun or verb acting prenominally' for tag in tags)
            or verb['pos'][0] != '動詞' or not has_kanji(verb['lemma'])
            or past['pos'][0] != '助動詞' or past['lemma'] != 'た' or past['surface'] != 'た'):
        return False
    # Commas can separate two modifiers (優れた、天才的な発想), and a
    # clipped sentence may stop before the noun. Leave both ambiguous.
    return (following['surface'] in {'。', '！', '？', '!', '?', '…'}
            and following['pos'][0] in {'補助記号', '記号'}
            or (following['surface'] in {'か', 'ん'} and following['pos'][0] == '助詞'))


def _is_prenominal_entry_from_particle_sequence(tokens: list[dict], entry) -> bool:
    """Reject prenominal-only entries assembled from source particles."""
    if len(tokens) < 2 or not isinstance(entry, dict):
        return False
    tags = [tag.lower() for sense in entry.get('senses', ()) for tag in sense.get('pos', ())]
    if not tags or any(not tag.startswith('pre-noun adjectival') for tag in tags):
        return False
    components = [component for token in tokens for component in token_components(token)]
    return bool(components) and all(component.pos and component.pos[0] == '助詞'
                                    for component in components)
