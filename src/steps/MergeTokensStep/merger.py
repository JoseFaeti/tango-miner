"""Greedy dictionary-based token merging."""

from src.JMDict import JMDict
from src.TokenProvenance import token_components

from .grammar_guards import (
    _contains_auxiliary_masu_connective,
    _crosses_incompatible_grammar,
    _is_auxiliary_oru_misread,
    _is_inflected_verb_homograph,
    _is_inflection_misread_as_noun,
    _is_interrogative_ni_before_naru,
    _is_kigakawatta_predicate,
    _is_naru_dake_verb_particle,
    _is_particle_boundary_misread,
    _is_past_predicate_misread_as_expression,
    _is_prenominal_entry_from_particle_sequence,
    _is_prenominal_entry_in_past_predicate,
)
from .helpers import (
    MERGE_BOUNDARY_RULES,
    _complete_kana_noun_entry_with_short_fragment,
    _has_useful_kana_only_sense,
    _is_contracted_kana_verb,
    _is_noun_arige,
    _is_prefixed_kana_noun,
    _is_split_kana_noun,
    _overlaps_complete_kana_noun,
    has_kanji,
    is_dictionary_expression,
)
from .recovery import prepare_tokens


def kaneru_verb_entry(word, jmdict):
    return next((entry for entry in jmdict.lookup_word(word) if any(
        any('verb' in pos.lower() for pos in sense['pos'])
        and (not sense.get('stagk') or word in sense['stagk'])
        and (not sense.get('stagr') or word in sense['stagr'])
        for sense in entry.get('senses', ()))), None)


def _merge_kaneru_verb(parts, jmdict):
    first, suffix = parts
    if first['pos'][:1] not in (['動詞'], ('動詞',)):
        return None
    if len(first['pos']) < 6 or not first['pos'][5].startswith('連用形'):
        return None
    if suffix['lemma'] not in ('かねる', '兼ねる') or suffix['pos'][0] not in ('動詞', '接尾辞'):
        return None
    word = first['surface'] + suffix['lemma']
    entry = kaneru_verb_entry(word, jmdict)
    if entry is None:
        return None
    return {'surface': first['surface'] + suffix['surface'], 'lemma': word,
            'base_form': word, 'reading': jmdict.get_reading(entry, word),
            'pos': ['動詞', *suffix['pos'][1:]], 'analysis_rule': 'jmdict_kaneru_verb',
            'components': tuple(component for token in parts for component in token_components(token))}


def _merge_toosu_verb(parts, jmdict):
    first, suffix = parts
    if not (first['pos'][:1] in (['動詞'], ('動詞',))
            and len(first['pos']) >= 6 and first['pos'][5].startswith('連用形')
            and suffix['pos'][:1] in (['動詞'], ('動詞',))
            and suffix['lemma'] in ('通す', 'とおす')):
        return None
    word = first['surface'] + suffix['lemma']
    entry = kaneru_verb_entry(word, jmdict)
    if entry is None:
        return None
    return {'surface': first['surface'] + suffix['surface'], 'lemma': word,
            'base_form': word, 'reading': jmdict.get_reading(entry, word),
            'pos': ['動詞', *suffix['pos'][1:]], 'analysis_rule': 'jmdict_toosu_verb',
            'components': tuple(c for token in parts for c in token_components(token))}


def _merge_uru_verb(parts, jmdict):
    first, suffix = parts
    if not (first['pos'][:1] in (['動詞'], ('動詞',))
            and len(first['pos']) >= 6 and first['pos'][5].startswith('連用形')
            and suffix['pos'][:1] in (['動詞'], ('動詞',))
            and suffix['lemma'] in ('得る', 'える', 'うる')):
        return None
    for ending in (suffix['lemma'], '得る', 'える', 'うる'):
        word = first['surface'] + ending
        entry = kaneru_verb_entry(word, jmdict)
        if entry is None:
            entry = next((e for e in jmdict.lookup_word(word)
                          if is_dictionary_expression(e)), None)
        if entry is not None:
            return {'surface': first['surface'] + suffix['surface'], 'lemma': word,
                    'base_form': word, 'reading': jmdict.get_reading(entry, word),
                    'pos': suffix['pos'], 'analysis_rule': 'jmdict_uru_verb',
                    'components': tuple(c for token in parts for c in token_components(token))}
    return None


def _merge_ojikeduku(parts, jmdict):
    first, suffix = parts
    if not (first['surface'] == 'おじけ' and first['lemma'] == 'おじける'
            and first['pos'][0] == '動詞'
            and ((suffix['lemma'] == 'づく' and suffix['pos'][0] == '動詞')
                 or (suffix['surface'] == 'づき' and suffix['pos'][:2] in
                     (('接尾辞', '名詞的'), ['接尾辞', '名詞的'])))):
        return None
    word = '怖気づく'
    entry = jmdict.get_best_entry(word) if jmdict.lookup_word(word) else None
    if entry is None:
        return None
    return {'surface': first['surface'] + suffix['surface'], 'lemma': word,
            'base_form': word, 'reading': jmdict.get_reading(entry, word),
            'pos': ('動詞', '一般', '*', '*', '五段-カ行', suffix['pos'][5]),
            'analysis_rule': 'jmdict_ojikeduku',
            'components': tuple(c for token in parts for c in token_components(token))}


def _merge_misokonau(parts, jmdict):
    first, suffix = parts
    if not (first['surface'] == '見' and first['lemma'] == '見る'
            and first['pos'][0] == '動詞' and first['pos'][5].startswith('連用形')
            and suffix['lemma'] == '損なう' and suffix['pos'][0] == '動詞'):
        return None
    word = '見損なう'
    entry = kaneru_verb_entry(word, jmdict)
    if entry is None:
        return None
    return {'surface': first['surface'] + suffix['surface'], 'lemma': word,
            'base_form': word, 'reading': jmdict.get_reading(entry, word),
            'pos': suffix['pos'], 'analysis_rule': 'jmdict_misokonau',
            'components': tuple(c for token in parts for c in token_components(token))}


def _merge_verb_compound(parts, jmdict):
    first, suffix = parts
    if not (first['pos'][:1] in (['動詞'], ('動詞',))
            and len(first['pos']) >= 6 and first['pos'][5].startswith('連用形')
            and tuple(suffix['pos'][:2]) == ('動詞', '非自立可能')):
        return None
    word = first['surface'] + suffix['lemma']
    entry = kaneru_verb_entry(word, jmdict)
    if entry is None:
        return None
    return {
        'surface': first['surface'] + suffix['surface'],
        'lemma': word, 'base_form': word, 'reading': jmdict.get_reading(entry, word),
        'pos': ['動詞', *suffix['pos'][1:]],
        'analysis_rule': 'jmdict_verb_compound',
        'components': tuple(c for token in parts for c in token_components(token)),
    }


def _lookup_inflected_adjective(tokens, jmdict):
    """Resolve a split adjective form through its JMdict dictionary form."""
    if len(tokens) < 2 or any(
        token.get('grammar_reserved') or token.get('analysis_rule') in MERGE_BOUNDARY_RULES
        for token in tokens
    ):
        return None

    past = (len(tokens) >= 3 and tokens[-1]['surface'] == tokens[-1]['lemma'] == 'た'
            and tokens[-1]['pos'][0] == '助動詞')
    adjective = tokens[-2] if past else tokens[-1]
    pos = adjective.get('pos') or ()
    lemma = adjective.get('base_form') or adjective.get('lemma')
    if (len(pos) < 6 or pos[0] != '形容詞' or not pos[5].startswith('連用形')
            or not lemma or not lemma.endswith('い')):
        return None

    if past:
        if (pos[5] != '連用形-促音便'
                or adjective['surface'] != lemma[:-1] + 'かっ'):
            return None
        lexical_tokens = tokens[:-1]
    else:
        if adjective['surface'] != lemma[:-1] + 'く':
            return None
        lexical_tokens = tokens

    if any(token['surface'] != token['lemma'] for token in lexical_tokens[:-1]):
        return None

    word = ''.join(token.get('base_form') or token['lemma'] for token in lexical_tokens)
    entries = jmdict.lookup_word(word)
    adjective_entries = [
        entry for entry in entries
        if any('adjective (keiyoushi)' in tag.lower()
               for sense in entry.get('senses', []) for tag in sense.get('pos', []))
    ]
    if not adjective_entries:
        return None
    best_entry = jmdict.get_best_entry(word)
    if best_entry not in adjective_entries:
        best_entry = adjective_entries[0]
    return word, entries, best_entry


def _merge_candidate(token_list, i, j, combined_text, offsets, jmdict, rejected,
                     max_end=None):
    """Return a dictionary merge for a candidate span, if eligible."""
    n = len(token_list)
    combined_surface = combined_text[offsets[i]:offsets[j]]
    # A merged card must be grounded in the text the learner will see.
    # Matching a concatenation of dictionary lemmas can invent an
    # unrelated word from inflected or grammatical tokens: for example,
    # おまち (polite stem of 待つ) used to become おまつ (black pine).
    # Surface matching still permits genuine compounds such as
    # おまもり, while leaving non-exact sequences as their original
    # tokens for high-recall mining.
    token_string = combined_surface
    # This attested mixed spelling uses kana for the final verb.
    # Keep the source surface while resolving the dictionary identity.
    if (combined_surface == '一刻をあらそう'
            and [t['surface'] for t in token_list[i:j]] == ['一刻', 'を', 'あらそう']
            and token_list[j - 1]['pos'][0] == '動詞'):
        token_string = '一刻を争う'
    definitions = jmdict.lookup_word(token_string)
    match_word = None
    inflected_adjective_match = False
    if not definitions:
        inflected_adjective = _lookup_inflected_adjective(token_list[i:j], jmdict)
        if inflected_adjective is None:
            return None
        token_string, definitions, match_word = inflected_adjective
        inflected_adjective_match = True

    def reject(reason):
        if rejected is not None:
            rejected.append({"surface": token_string, "start_token": i, "end_token": j,
                             "components": [t["surface"] for t in token_list[i:j]], "reason": reason})

    if _contains_auxiliary_masu_connective(token_list[i:j]):
        reject("auxiliary_masu_connective")
        return None

    max_end = max_end if max_end is not None else len(token_list)
    if _overlaps_complete_kana_noun(token_list, i, j, max_end, jmdict):
        reject("overlapped_by_complete_kana_noun")
        return None

    complete_kana_noun_entry = _complete_kana_noun_entry_with_short_fragment(
        token_list[i:j], definitions, jmdict)
    kana_entry_context = (
        not has_kanji(token_string)
        and not _has_useful_kana_only_sense(definitions)
        and not _is_prefixed_kana_noun(token_list[i:j], definitions)
        and not _is_split_kana_noun(token_list[i:j], definitions)
        and complete_kana_noun_entry is None
        and not _is_noun_arige(token_list[i:j], definitions)
        and not (token_string == 'むこうみず'
                 and [t['surface'] for t in token_list[i:j]] == ['むこう', 'みず']
                 and all(tuple(t['pos'][:2]) == ('名詞', '普通名詞') for t in token_list[i:j])
                 and j < n and token_list[j]['surface'] == 'な'
                 and token_list[j]['lemma'] == 'だ' and token_list[j]['pos'][0] == '助動詞')
        and not (token_string == 'まけずぎらい'
                and [t['surface'] for t in token_list[i:j]] == ['まけ', 'ず', 'ぎらい'])
    )
    if (kana_entry_context and not inflected_adjective_match
            and not any(_is_contracted_kana_verb(token_list[i:j], entry)
                        for entry in definitions)):
        reject("kana_entry_not_eligible_for_merge")
        return None
    if kana_entry_context and match_word is None:
        match_word = jmdict.get_best_entry(token_string)
    if (kana_entry_context and not inflected_adjective_match
            and not _is_contracted_kana_verb(token_list[i:j], match_word)):
        reject("kana_entry_not_eligible_for_merge")
        return None
    if match_word is None:
        match_word = complete_kana_noun_entry or jmdict.get_best_entry(token_string)
    if not match_word:
        reject("no_best_entry")
        return None
    if _is_naru_dake_verb_particle(token_list, i, j):
        reject("naru_dake_verb_particle")
        return None
    if _is_interrogative_ni_before_naru(token_list, i, j):
        reject("interrogative_ni_before_naru")
        return None
    if any(not token["surface"] for token in token_list[i:j]):
        visible_tokens = [token for token in token_list[i:j] if token["surface"]]
        if len(visible_tokens) == 1 and visible_tokens[0]["pos"][0] == "動詞":
            source_token = visible_tokens[0]
            source_lemma = source_token.get("base_form") or source_token["lemma"]
            candidate_lemma = match_word if isinstance(match_word, str) else token_string
            if candidate_lemma != source_lemma:
                entry_tags = ([tag.lower() for sense in match_word.get("senses", [])
                               for tag in sense.get("pos", [])]
                              if isinstance(match_word, dict) else [])
                has_compatible_sense = any(
                    ("verb" in tag and not tag.startswith(("noun", "adverb", "auxiliary")))
                    or tag.startswith(("interjection", "expression"))
                    for tag in entry_tags
                )
                if not has_compatible_sense:
                    # Keep 来る when its visible stem 来 only matches a non-verb entry.
                    reject("empty_surface_verb_lemma_conflict")
                    return None
    if (token_string in {'思いで', 'おもいで'} and j - i == 2
            and token_list[i]['lemma'] in {'思い', 'おもい'}
            and token_list[i]['pos'][0] == '名詞'
            and token_list[i + 1]['surface'] == 'で'
            and token_list[i + 1]['pos'][0] in {'助詞', '助動詞'}):
        reject('omoi_de_morphological_boundary')
        return None
    if token_string == '下って' and j - i == 2:
        first, second = token_list[i:j]
        noun_particle = (first['lemma'] == '下' and first['pos'][0] == '名詞'
                         and second['surface'] == 'って' and second['pos'][0] == '助詞')
        object_verb = (i > 0 and token_list[i - 1]['surface'] == 'を'
                       and tuple(token_list[i - 1]['pos'][:2]) == ('助詞', '格助詞')
                       and first['lemma'] == '下る' and first['pos'][0] == '動詞'
                       and second['surface'] == 'て'
                       and tuple(second['pos'][:2]) == ('助詞', '接続助詞'))
        if noun_particle or object_verb:
            reject('kudatte_particle_or_object_verb')
            return None
    if token_string == 'ちょっと見':
        following = token_list[j] if j < n else None
        if (following is not None
                and not (following['pos'][0] in {'補助記号', '記号'}
                         or (following['pos'][0] == '助詞'
                             and tuple(following['pos'][:2]) != ('助詞', '接続助詞'))
                         or (following['pos'][0] == '助動詞'
                             and following['lemma'] in {'だ', 'です'}))):
            reject('chotto_mi_requires_noun_context')
            return None
    # In 従っておく, 従って is the て-form of 従う, not the
    # dictionary adverb meaning "therefore". Preserve its verb evidence.
    if (token_string == '従って' and j < n
            and token_list[i]['lemma'] == '従う'
            and token_list[j]['lemma'] == 'おく'
            and tuple(token_list[j]['pos'][:2]) == ('動詞', '非自立可能')):
        reject('te_oku_verb_not_adverb')
        return None
    # A case-marked complement supports the verb rather than the adverb
    # meaning "in total"; preserve the original verb and connective particle.
    if (token_string == 'あわせて' and j - i == 2 and i > 0
            and token_list[i]['lemma'] == 'あわせる'
            and token_list[i]['pos'][0] == '動詞'
            and token_list[i + 1]['surface'] == 'て'
            and tuple(token_list[i + 1]['pos'][:2]) == ('助詞', '接続助詞')
            and token_list[i - 1]['surface'] in {'を', 'に'}
            and tuple(token_list[i - 1]['pos'][:2]) == ('助詞', '格助詞')):
        reject('awasete_verb_with_complement')
        return None
    # Sudachi analyzes both the adverb and verb reading as 追っ + て.
    if (token_string == '追って' and j - i == 2
            and token_list[i]['lemma'] == '追う'
            and token_list[i]['pos'][0] == '動詞'
            and token_list[i + 1]['surface'] == 'て'
            and tuple(token_list[i + 1]['pos'][:2]) == ('助詞', '接続助詞')):
        argument = i - 1
        while argument >= 0 and token_list[argument]['pos'][0] == '副詞':
            argument -= 1
        marker = token_list[argument] if argument >= 0 else None
        case_marked_object = (marker is not None and marker['surface'] == 'を'
                              and tuple(marker['pos'][:2]) == ('助詞', '格助詞'))
        following = token_list[j] if j < n else None
        case_marked_subject_coming = (
            marker is not None and marker['surface'] == 'が'
            and tuple(marker['pos'][:2]) == ('助詞', '格助詞')
            and following is not None and following['lemma'] == 'くる'
            and tuple(following['pos'][:2]) == ('動詞', '非自立可能'))
        if case_marked_object or case_marked_subject_coming:
            reject('ou_te_case_marked_verb')
            return None
    if (_is_past_predicate_misread_as_expression(token_list, i, j, match_word)
            or _is_particle_boundary_misread(token_list, i, j)
            or _is_inflection_misread_as_noun(token_list, i, j, match_word)
            or _is_auxiliary_oru_misread(token_list, i, j)
            or (any(t.get('analysis_rule') == 'object_tsureru_motion' for t in token_list[i:j])
                and not (token_list[i].get('analysis_rule') == 'object_tsureru_motion'
                         and j - i >= 3))):
        reject("inflection_or_motion_boundary")
        return None
    if (token_string in {'なくして', 'なくしては'} and j - i in (2, 3)
            and token_list[i]['lemma'] in {'なくす', '無くす', '失くす'}
            and token_list[i]['pos'][0] == '動詞'
            and token_list[i + 1]['surface'] == 'て'
            and tuple(token_list[i + 1]['pos'][:2]) == ('助詞', '接続助詞')):
        reject('nakusu_verb_connective')
        return None
    if _is_inflected_verb_homograph(token_list, i, j, definitions, jmdict):
        reject("inflected_verb_homograph")
        return None
    if _is_kigakawatta_predicate(token_list, i, j):
        reject("kigakawatta_predicate")
        return None
    if _is_prenominal_entry_from_particle_sequence(token_list[i:j], match_word):
        reject("prenominal_entry_from_particle_sequence")
        return None
    if _is_prenominal_entry_in_past_predicate(token_list, i, j, match_word):
        reject("prenominal_in_past_predicate")
        return None
    if _crosses_incompatible_grammar(token_list[i:j], match_word):
        reject("incompatible_grammar")
        return None

    jmdict_pos = "exp"
    if hasattr(jmdict, "get_pos"):
        jmdict_pos = jmdict.get_pos(match_word)
    elif hasattr(match_word, "pos"):
        jmdict_pos = match_word.pos

    if isinstance(jmdict_pos, str):
        new_pos = [jmdict_pos, "*", "*", "*", "*", "*"]
    elif isinstance(jmdict_pos, list):
        new_pos = jmdict_pos + ["*"] * max(0, 6 - len(jmdict_pos))
    else:
        new_pos = list(token_list[j - 1]["pos"])

    lemma_str = match_word if isinstance(match_word, str) else token_string
    return {
        "surface": combined_surface,
        "lemma": lemma_str,
        "base_form": lemma_str,
        "reading": jmdict.get_reading(match_word, token_string),
        "analysis_rule": "jmdict_surface_merge",
        "dictionary_expression": is_dictionary_expression(match_word),
        "pos": new_pos,
        "components": tuple(
            component
            for token in token_list[i:j]
            for component in token_components(token)
        ),
    }


def _merge_nandemo_arimasen(parts, jmdict):
    if not (parts[0]['surface'] in ('なん', '何')
            and [t['surface'] for t in parts[1:]] == ['で', 'も', 'あり', 'ませ', 'ん']
            and parts[0]['pos'][0] == '代名詞'
            and [t['lemma'] for t in parts[3:]] == ['ある', 'ます', 'ぬ']):
        return None
    word = 'なんでもない'
    entry = jmdict.get_best_entry(word) if jmdict.lookup_word(word) else None
    if not is_dictionary_expression(entry):
        return None
    return {
        'surface': ''.join(t['surface'] for t in parts),
        'lemma': word, 'base_form': word, 'reading': jmdict.get_reading(entry, word),
        'pos': ['exp', '*', '*', '*', '*', '*'], 'dictionary_expression': True,
        'analysis_rule': 'jmdict_nandemo_arimasen',
        'components': tuple(c for token in parts for c in token_components(token)),
    }


def _merge_itai_me_ni_au(parts, jmdict):
    adjective, noun, particle, verb = parts
    if not (adjective['surface'] == adjective['lemma'] == '痛い'
            and adjective['pos'][0] == '形容詞'
            and noun['surface'] == noun['lemma'] == '目' and noun['pos'][0] == '名詞'
            and particle['surface'] == 'に' and particle['pos'][0] == '助詞'
            and verb['lemma'] in ('あう', '遭う') and verb['pos'][0] == '動詞'):
        return None
    word = '痛い目に遭う' if verb['lemma'] == '遭う' else '痛い目にあう'
    entry = jmdict.get_best_entry(word) if jmdict.lookup_word(word) else None
    if not is_dictionary_expression(entry):
        return None
    return {
        'surface': ''.join(t['surface'] for t in parts),
        'lemma': word, 'base_form': word, 'reading': jmdict.get_reading(entry, word),
        'pos': ['exp', '*', '*', '*', '*', '*'], 'dictionary_expression': True,
        'analysis_rule': 'jmdict_itai_me_ni_au',
        'components': tuple(c for token in parts for c in token_components(token)),
    }


def _merge_kiku_expression(parts, jmdict):
    noun = parts[0]
    if noun['surface'] != noun['lemma'] or noun['pos'][0] != '名詞':
        return None
    rest = parts[1:]
    if len(rest) == 3 and noun['lemma'] == '気':
        particle, verb, auxiliary = rest
        if not (particle['surface'] == 'を' and particle['pos'][0] == '助詞'
                and verb['surface'] == '利か' and verb['lemma'] == '利く'
                and verb['pos'][0] == '動詞' and auxiliary['lemma'] == 'せる'
                and auxiliary['pos'][0] == '助動詞'):
            return None
        word = '気を利かす'
    else:
        if len(rest) == 2:
            particle, verb = rest
            if particle['pos'][0] != '助詞':
                return None
            particle_surface = particle['surface']
        elif len(rest) == 1:
            verb = rest[0]
            particle_surface = ''
        else:
            return None
        if verb['pos'][0] != '動詞':
            return None
        if noun['lemma'] == '気' and particle_surface == 'が' and verb['lemma'] in ('利く', 'きく'):
            word = '気が利く'
        elif noun['lemma'] == '気' and particle_surface == 'を' and verb['lemma'] in ('利かす', 'きかす'):
            word = '気を利かす'
        elif noun['lemma'] == '口' and particle_surface in ('', 'を') and verb['lemma'] in ('利く', 'きく', '利ける', 'きける'):
            word = '口をきく'
        else:
            return None
    entry = jmdict.get_best_entry(word) if jmdict.lookup_word(word) else None
    if not is_dictionary_expression(entry):
        return None
    return {
        'surface': ''.join(t['surface'] for t in parts),
        'lemma': word, 'base_form': word, 'reading': jmdict.get_reading(entry, word),
        'pos': ['exp', '*', '*', '*', '*', '*'], 'dictionary_expression': True,
        'analysis_rule': 'jmdict_kiku_expression',
        'components': tuple(c for token in parts for c in token_components(token)),
    }


def _merge_kaze_wo_hiku(parts, jmdict):
    noun, particle, verb = parts
    if not (noun['surface'] == noun['lemma'] == '風邪' and noun['pos'][0] == '名詞'
            and particle['surface'] == 'を' and particle['pos'][0] == '助詞'
            and verb['lemma'] in ('引く', 'ひく') and verb['pos'][0] == '動詞'):
        return None
    word = '風邪を引く'
    entry = jmdict.get_best_entry(word) if jmdict.lookup_word(word) else None
    if not is_dictionary_expression(entry):
        return None
    return {
        'surface': ''.join(t['surface'] for t in parts),
        'lemma': word, 'base_form': word, 'reading': jmdict.get_reading(entry, word),
        'pos': ['exp', '*', '*', '*', '*', '*'], 'dictionary_expression': True,
        'analysis_rule': 'jmdict_kaze_wo_hiku',
        'components': tuple(c for token in parts for c in token_components(token)),
    }


def _merge_mattou_suru(parts, jmdict):
    stem, verb = parts
    if not (stem['surface'] in ('まっとう', '全う')
            and stem['lemma'] in ('まっとう', '全う')
            and verb['lemma'] == 'する' and verb['pos'][0] == '動詞'):
        return None
    word = '全うする'
    entry = jmdict.get_best_entry(word) if jmdict.lookup_word(word) else None
    if not is_dictionary_expression(entry):
        return None
    return {
        'surface': ''.join(t['surface'] for t in parts),
        'lemma': word, 'base_form': word, 'reading': jmdict.get_reading(entry, word),
        'pos': ['exp', '*', '*', '*', '*', '*'], 'dictionary_expression': True,
        'analysis_rule': 'jmdict_mattou_suru',
        'components': tuple(c for token in parts for c in token_components(token)),
    }


def _merge_me_wo_tsuburu(parts, jmdict):
    """Recover the expression when its final verb is inflected."""
    noun, particle, verb = parts
    if not (noun['surface'] in ('目', 'め') and noun['lemma'] in ('目', 'め')
            and noun['pos'][0] == '名詞'
            and particle['surface'] == 'を' and particle['pos'][0] == '助詞'
            and verb['lemma'] in ('つぶる', '瞑る') and verb['pos'][0] == '動詞'):
        return None
    word = '目をつぶる'
    entry = jmdict.get_best_entry(word) if jmdict.lookup_word(word) else None
    if not is_dictionary_expression(entry):
        return None
    return {
        'surface': ''.join(t['surface'] for t in parts),
        'lemma': word, 'base_form': word,
        'reading': jmdict.get_reading(entry, word),
        'pos': ['exp', '*', '*', '*', '*', '*'],
        'dictionary_expression': True,
        'analysis_rule': 'jmdict_me_wo_tsuburu',
        'components': tuple(c for token in parts for c in token_components(token)),
    }


def _merge_hitsuyou_to_suru(parts, jmdict):
    noun, particle, verb = parts
    if not (noun['surface'] == noun['lemma'] == '必要'
            and particle['surface'] == 'と' and particle['pos'][0] == '助詞'
            and verb['lemma'] == 'する' and verb['pos'][0] == '動詞'):
        return None
    word = '必要とする'
    entry = jmdict.get_best_entry(word) if jmdict.lookup_word(word) else None
    if not is_dictionary_expression(entry):
        return None
    return {
        'surface': ''.join(t['surface'] for t in parts),
        'lemma': word, 'base_form': word, 'reading': jmdict.get_reading(entry, word),
        'pos': ['exp', '*', '*', '*', '*', '*'], 'dictionary_expression': True,
        'analysis_rule': 'jmdict_hitsuyou_to_suru',
        'components': tuple(c for token in parts for c in token_components(token)),
    }


def _merge_nemuri_ni_tsuku(parts, jmdict):
    noun, particle, verb = parts
    if not (noun['surface'] == noun['lemma'] == '眠り'
            and particle['surface'] == 'に' and particle['pos'][0] == '助詞'
            and verb['lemma'] in ('つく', '付く') and verb['pos'][0] == '動詞'):
        return None
    word = '眠りにつく'
    entry = jmdict.get_best_entry(word) if jmdict.lookup_word(word) else None
    if not is_dictionary_expression(entry):
        return None
    return {
        'surface': ''.join(t['surface'] for t in parts),
        'lemma': word, 'base_form': word, 'reading': jmdict.get_reading(entry, word),
        'pos': ['exp', '*', '*', '*', '*', '*'], 'dictionary_expression': True,
        'analysis_rule': 'jmdict_nemuri_ni_tsuku',
        'components': tuple(c for token in parts for c in token_components(token)),
    }


def _merge_todome_wo_sasu(parts, jmdict):
    noun, particle, verb = parts
    if not (noun['surface'] == noun['lemma'] == 'とどめ'
            and noun['pos'][0] == '名詞'
            and particle['surface'] == 'を' and particle['pos'][0] == '助詞'
            and verb['lemma'] in ('さす', '刺す') and verb['pos'][0] == '動詞'):
        return None
    word = 'とどめを刺す'
    entry = jmdict.get_best_entry(word) if jmdict.lookup_word(word) else None
    if not is_dictionary_expression(entry):
        return None
    return {
        'surface': ''.join(t['surface'] for t in parts),
        'lemma': word, 'base_form': word, 'reading': jmdict.get_reading(entry, word),
        'pos': ['exp', '*', '*', '*', '*', '*'], 'dictionary_expression': True,
        'analysis_rule': 'jmdict_todome_wo_sasu',
        'components': tuple(c for token in parts for c in token_components(token)),
    }


def _merge_me_wo_samasu(parts, jmdict):
    noun, particle, verb = parts
    if not (noun['surface'] in ('目', 'め') and noun['lemma'] in ('目', 'め')
            and particle['surface'] == 'を' and particle['pos'][0] == '助詞'
            and verb['lemma'] in ('さます', '覚ます') and verb['pos'][0] == '動詞'):
        return None
    word = '目を覚ます'
    entry = jmdict.get_best_entry(word) if jmdict.lookup_word(word) else None
    if not is_dictionary_expression(entry):
        return None
    return {
        'surface': ''.join(t['surface'] for t in parts),
        'lemma': word, 'base_form': word, 'reading': jmdict.get_reading(entry, word),
        'pos': ['exp', '*', '*', '*', '*', '*'], 'dictionary_expression': True,
        'analysis_rule': 'jmdict_me_wo_samasu',
        'components': tuple(c for token in parts for c in token_components(token)),
    }


def _merge_mi_wo_kawasu(parts, jmdict):
    noun, particle, verb = parts
    if not (noun['surface'] in ('身', 'み') and noun['pos'][0] == '名詞'
            and particle['surface'] == 'を' and particle['pos'][:2] in
            (('助詞', '格助詞'), ['助詞', '格助詞'])
            and verb['lemma'] in ('かわす', '躱す') and verb['pos'][0] == '動詞'):
        return None
    word = '身をかわす'
    entry = jmdict.get_best_entry(word) if jmdict.lookup_word(word) else None
    if not is_dictionary_expression(entry):
        return None
    return {
        'surface': ''.join(t['surface'] for t in parts),
        'lemma': word, 'base_form': word, 'reading': jmdict.get_reading(entry, word),
        'pos': ['exp', '*', '*', '*', '*', '*'], 'dictionary_expression': True,
        'analysis_rule': 'jmdict_mi_wo_kawasu',
        'components': tuple(c for token in parts for c in token_components(token)),
    }


def _merge_pinto_kuru(parts, jmdict):
    """Recover the inflected expression, including dialectal こん."""
    verb = parts[2]
    if not (parts[0]['surface'] in ('ピン', 'ぴん') and parts[1]['surface'] == 'と'
            and ((verb['pos'][0] == '動詞' and verb['lemma'] in ('来る', 'くる'))
                 or verb['surface'] == 'こん')):
        return None
    word = parts[0]['surface'] + 'と来る'
    entries = jmdict.lookup_word(word)
    entry = jmdict.get_best_entry(word) if entries else None
    if not is_dictionary_expression(entry):
        return None
    return {
        'surface': ''.join(t['surface'] for t in parts),
        'lemma': word, 'base_form': word,
        'reading': jmdict.get_reading(entry, word),
        'pos': ['exp', '*', '*', '*', '*', '*'],
        'dictionary_expression': True,
        'analysis_rule': 'jmdict_pinto_kuru',
        'components': tuple(c for token in parts for c in token_components(token)),
    }


def _merge_adjective_stem(tokens, i, boundary, jmdict):
    """Recover a split dictionary adjective before appearance or -garu."""
    for end in range(min(boundary, i + 4), i + 1, -1):
        stem = tokens[end - 1]
        if end >= len(tokens) or stem['pos'][0] not in {'形容詞', '接尾辞'}:
            continue
        if not stem['lemma'].endswith('い') or stem['surface'] != stem['lemma'][:-1]:
            continue
        following = tokens[end]
        if not ((following['surface'] == 'そう' and following['pos'][:2] in
                 (('形状詞', '助動詞語幹'), ['形状詞', '助動詞語幹']))
                or (following['lemma'] == 'がる' and following['pos'][:2] in
                    (('接尾辞', '動詞的'), ['接尾辞', '動詞的']))):
            continue
        parts = tokens[i:end]
        if any(t['pos'][0] in {'助詞', '助動詞', '補助記号', '記号'} for t in parts):
            continue
        surface = ''.join(t['surface'] for t in parts)
        word = surface + 'い'
        entry = jmdict.get_best_entry(word) if jmdict.lookup_word(word) else None
        if not isinstance(entry, dict) or not any(
                tag.lower() == 'adjective (keiyoushi)'
                for sense in entry.get('senses', []) for tag in sense.get('pos', [])):
            continue
        forms = entry.get('kanji', []) or entry.get('reading', [])
        lemma = forms[0]['form'] if forms else word
        return {
            'surface': surface, 'lemma': lemma, 'base_form': lemma,
            'reading': jmdict.get_reading(entry, word),
            'pos': ['形容詞', '一般', '*', '*', '形容詞', '語幹-一般'],
            'analysis_rule': 'jmdict_adjective_stem',
            'components': tuple(c for token in parts for c in token_components(token)),
        }, end
    return None


def _merge_omitted_particle(token_list, i, next_reserved, jmdict):
    """Recover dictionary expressions with an omitted object particle."""
    if i + 1 < len(token_list) and next_reserved > i + 1:
        noun, verb = token_list[i:i + 2]
        if (noun['pos'][0] == '名詞' and verb['pos'][0] == '動詞'
                and (noun['surface'] == noun['lemma']
                     or noun.get('analysis_rule') == 'mi_kawashi_boundary')):
            word = noun['lemma'] + 'を' + verb['lemma']
            entries = jmdict.lookup_word(word)
            entry = jmdict.get_best_entry(word) if entries else None
            if is_dictionary_expression(entry):
                return {
                    'surface': noun['surface'] + verb['surface'],
                    'lemma': word, 'base_form': word,
                    'reading': jmdict.get_reading(entry, word),
                    'pos': ['exp', '*', '*', '*', '*', '*'],
                    'dictionary_expression': True,
                    'analysis_rule': 'jmdict_omitted_object_particle',
                    'components': tuple(c for token in (noun, verb)
                                        for c in token_components(token)),
                }
    return None


def combine_tokens_jmdict(
    token_list: list[dict],
    jmdict: JMDict,
    max_lookahead: int = 10,
    rejected: list | None = None,
) -> list[dict]:
    """Greedily merge adjacent lexical compounds recognized by JMdict."""
    token_list = prepare_tokens(token_list, jmdict)
    merged_tokens = []
    n = len(token_list)
    surfaces = [token["surface"] for token in token_list]
    combined_text = "".join(surfaces)
    offsets = [0]
    for surface in surfaces:
        offsets.append(offsets[-1] + len(surface))
    # Exact dictionary merges may not cross reserved grammar or synthetic
    # boundary-repair tokens. The omitted-particle fallback only uses the
    # reserved boundary, so keep it separate.
    next_reserved = [n] * n
    next_merge_boundary = [n] * n
    reserved_boundary = merge_boundary = n
    for index in range(n - 1, -1, -1):
        token = token_list[index]
        if token.get('grammar_reserved'):
            reserved_boundary = merge_boundary = index
        elif token.get('analysis_rule') in MERGE_BOUNDARY_RULES:
            merge_boundary = index
        next_reserved[index] = reserved_boundary
        next_merge_boundary[index] = merge_boundary
    i = 0

    while i < n:
        if token_list[i].get('grammar_reserved'):
            merged_tokens.append(token_list[i])
            i += 1
            continue
        if i + 2 <= min(n, next_merge_boundary[i]):
            candidate = (_merge_mattou_suru(token_list[i:i + 2], jmdict)
                         or _merge_kiku_expression(token_list[i:i + 2], jmdict)
                         or _merge_kaneru_verb(token_list[i:i + 2], jmdict)
                         or _merge_toosu_verb(token_list[i:i + 2], jmdict)
                         or _merge_uru_verb(token_list[i:i + 2], jmdict)
                         or _merge_misokonau(token_list[i:i + 2], jmdict)
                         or _merge_ojikeduku(token_list[i:i + 2], jmdict)
                         or _merge_verb_compound(token_list[i:i + 2], jmdict))
            if candidate is not None:
                merged_tokens.append(candidate)
                i += 2
                continue
        if i + 6 <= min(n, i + max_lookahead, next_merge_boundary[i]):
            candidate = _merge_nandemo_arimasen(token_list[i:i + 6], jmdict)
            if candidate is not None:
                merged_tokens.append(candidate)
                i += 6
                continue
        if i + 4 <= min(n, i + max_lookahead, next_merge_boundary[i]):
            candidate = (_merge_kiku_expression(token_list[i:i + 4], jmdict)
                         or _merge_itai_me_ni_au(token_list[i:i + 4], jmdict))
            if candidate is not None:
                merged_tokens.append(candidate)
                i += 4
                continue
        if i + 3 <= min(n, i + max_lookahead, next_merge_boundary[i]):
            candidate = (_merge_kiku_expression(token_list[i:i + 3], jmdict)
                         or _merge_kaze_wo_hiku(token_list[i:i + 3], jmdict)
                         or _merge_me_wo_tsuburu(token_list[i:i + 3], jmdict)
                         or _merge_me_wo_samasu(token_list[i:i + 3], jmdict)
                         or _merge_todome_wo_sasu(token_list[i:i + 3], jmdict)
                         or _merge_mi_wo_kawasu(token_list[i:i + 3], jmdict)
                         or _merge_hitsuyou_to_suru(token_list[i:i + 3], jmdict)
                         or _merge_nemuri_ni_tsuku(token_list[i:i + 3], jmdict)
                         or _merge_pinto_kuru(token_list[i:i + 3], jmdict))
            if candidate is not None:
                merged_tokens.append(candidate)
                i += 3
                continue
        stem_match = _merge_adjective_stem(token_list, i, next_reserved[i], jmdict)
        if stem_match is not None:
            candidate, i = stem_match
            merged_tokens.append(candidate)
            continue
        match_found = False
        for j in range(min(n, i + max_lookahead, next_merge_boundary[i]), i + 1, -1):
            candidate = _merge_candidate(
                token_list, i, j, combined_text, offsets, jmdict, rejected,
                max_end=min(n, i + max_lookahead, next_merge_boundary[i]),
            )
            if candidate is None:
                continue
            merged_tokens.append(candidate)
            i = j
            match_found = True
            break

        if not match_found:
            candidate = _merge_omitted_particle(token_list, i, next_reserved[i], jmdict)
            if candidate is not None:
                merged_tokens.append(candidate)
                i += 2
                continue

        if not match_found:
            merged_tokens.append(token_list[i])
            i += 1

    return merged_tokens
