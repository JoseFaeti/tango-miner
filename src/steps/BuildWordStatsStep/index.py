from dataclasses import replace

from src.Artifact import Artifact
from src.JMDict import is_noun_sense
from src.PipelineStep import PipelineStep
from src.SegmentedSentence import SegmentedSentence
from src.steps.LexicalDeduplicationStep.index import LEXICAL_SOURCE_FORMS
from src.steps.ProcessingStep.index import ProcessingStep
from src.steps.TokenizeStep.index import is_useless, kata_to_hira
from src.TokenizedSentence import TokenizedSentence
from src.TokenProvenance import token_components
from src.WordStats import WordStats

PROGRESS_INTERVAL = 200

OKURU_DESTINATION_NOUNS = {
    "おもて", "表", "駅", "家", "町", "街", "村", "王国", "学校", "会社", "病院",
    "空港", "港", "店", "外", "中", "地上", "天国", "地獄", "現地", "故郷", "部屋",
}
OKURU_PERSON_NOUNS = {
    "人", "男", "女", "兵", "兵士", "子", "子供", "友人", "家族", "客", "患者",
    "相手", "人間", "者", "捕虜", "騎士", "王", "王子", "姫",
}
OKURU_SHIPMENT_OBJECTS = {"荷物", "小包", "手紙", "郵便", "メール", "書類", "封書"}
OKURU_GIFT_OBJECTS = {"プレゼント", "ギフト", "贈り物", "記念品", "ご褒美", "褒美"}
OKURU_AWARD_OBJECTS = {"賞", "賞品", "賞金", "賞状", "褒賞", "栄誉"}


def _token_lemma(token):
    return token.get("base_form") or token.get("lemma") or token.get("surface", "")


def _is_destination_noun(token):
    pos = token.get("pos", ())
    lemma = _token_lemma(token)
    if lemma in OKURU_DESTINATION_NOUNS:
        return True
    return (len(pos) > 2 and pos[0] == "名詞" and pos[1] == "固有名詞"
            and pos[2] in {"地名", "地域"})


def _has_okuru_transport_context(tokens, position, span, sentence):
    if position < 2:
        return False
    marker = tokens[position - 1]
    location = tokens[position - 2]
    if not _is_destination_noun(location):
        return False
    destination = (
        marker.get("surface") in {"まで", "へ"}
        or marker.get("surface") == "に" and _token_lemma(location) in OKURU_DESTINATION_NOUNS
    )
    if not destination:
        return False

    has_person_object = False
    for index in range(max(0, position - 10), position - 2):
        person_pos = tokens[index].get("pos", ())
        is_person = ((person_pos and person_pos[0] == "代名詞")
                     or _token_lemma(tokens[index]) in OKURU_PERSON_NOUNS)
        if not is_person or tokens[index + 1].get("surface") != "を":
            continue
        phrase = tokens[index + 2:position - 2]
        if all(
            (part.get("pos", ()) and part["pos"][0] in {
                "名詞", "形状詞", "連体詞", "副詞", "接頭詞",
            }) or (part.get("surface") == "の" and part.get("pos", ())
                   and part["pos"][0] == "助詞")
            for part in phrase
        ):
            has_person_object = True
            break
    if has_person_object:
        return True

    if position + 2 >= len(tokens) or tokens[position + 1].get("surface") != "て":
        return False
    helper = tokens[position + 2]
    helper_pos = helper.get("pos", ())
    if (_token_lemma(helper) not in {"くれる", "やる", "くださる"}
            or not helper_pos or helper_pos[0] != "動詞" or len(helper_pos) < 2
            or helper_pos[1] != "非自立可能"):
        return False

    cursor = span[1]
    for token in tokens[position + 1:position + 3]:
        surface = token.get("surface", "")
        start = sentence.find(surface, cursor) if surface else -1
        if start < 0 or sentence[cursor:start].strip():
            return False
        cursor = start + len(surface)
    return True


def _okuru_context(tokens, position, sentence, span):
    token = tokens[position]
    if (token.get("lemma") != "おくる" or span[0] < 0
            or sentence[span[0]:span[1]] != token.get("surface")):
        return ""

    direct_object = None
    if position >= 2 and tokens[position - 1].get("surface") == "を":
        direct_object = _token_lemma(tokens[position - 2])

    contexts = set()
    if direct_object in OKURU_SHIPMENT_OBJECTS:
        contexts.add("okuru_shipment")
    if direct_object in OKURU_GIFT_OBJECTS:
        contexts.add("okuru_gift")
    if direct_object in OKURU_AWARD_OBJECTS:
        contexts.add("okuru_award")
    if _has_okuru_transport_context(tokens, position, span, sentence):
        contexts.add("okuru_transport")
    return next(iter(contexts)) if len(contexts) == 1 else ""


def _is_candidate_from_nonstandard_desu_ka_ending(tokens, position, sentence, span):
    """Reject candidates crossing the token-supported final でちか boundary."""
    token = tokens[position]

    def is_chika_adverb(candidate):
        pos = candidate.get("pos", ())
        return (candidate.get("surface") == candidate.get("lemma") == "ちか"
                and pos and pos[0] == "副詞")

    if is_chika_adverb(token):
        chika_position = position
    elif position + 1 < len(tokens) and is_chika_adverb(tokens[position + 1]):
        chika_position = position + 1
    else:
        return False

    chika = tokens[chika_position]

    def is_ending_or_punctuation(part):
        pos = part.get("pos") or ()
        return (bool(pos) and pos[0] in {"補助記号", "記号"}
                or len(pos) > 1 and pos[0] == "助詞" and pos[1] == "終助詞")

    def is_clause_boundary_punctuation(part):
        pos = part.get("pos") or ()
        return (len(pos) > 1 and pos[0] in {"補助記号", "記号"}
                and pos[1] in {"句点", "読点"})

    if chika_position == 0:
        return False
    previous = tokens[chika_position - 1]
    components = token_components(previous)
    if (not components or "".join(part.surface for part in components) != previous.get("surface")
            or components[-1].surface != "で" or not components[-1].pos):
        return False
    last_pos = components[-1].pos[0]
    grammatical_de = last_pos in {"助詞", "助動詞"}
    isolated_conjunction_de = (
        chika_position == position
        and len(components) == 1
        and previous.get("surface") == "で"
        and last_pos == "接続詞"
    )
    if not (grammatical_de or isolated_conjunction_de):
        return False

    if span[0] < 0:
        return False
    if chika_position == position:
        if sentence[span[0]:span[1]] != chika["surface"]:
            return False
        chika_end = span[1]
    else:
        if sentence[span[0]:span[1]] != token.get("surface"):
            return False
        suffix = sentence[span[1]:]
        leading_space = len(suffix) - len(suffix.lstrip())
        chika_start = span[1] + leading_space
        if not sentence[chika_start:].startswith(chika["surface"]):
            return False
        chika_end = chika_start + len(chika["surface"])

    clause_boundary = False
    cursor = chika_end
    for part in tokens[chika_position + 1:]:
        if not is_ending_or_punctuation(part):
            return clause_boundary
        surface = part.get("surface", "")
        if surface:
            suffix = sentence[cursor:]
            leading_space = len(suffix) - len(suffix.lstrip())
            part_start = cursor + leading_space
            if not sentence[part_start:].startswith(surface):
                return False
            cursor = part_start + len(surface)
        if is_clause_boundary_punctuation(part):
            clause_boundary = True

    return True


def _is_case_marked_jmdict_noun(token, tokens, position, sentence, span, dictionary, noun_cache):
    """Allow dictionary-backed common nouns that Sudachi labels as proper nouns in context."""
    pos = token.get("pos", ())
    if (not dictionary or len(pos) < 2 or (pos[0], pos[1]) != ("名詞", "固有名詞")
            or position + 2 >= len(tokens) or span[0] < 0
            or sentence[span[0]:span[1]] != token.get("surface")):
        return False

    following = tokens[position + 1]
    following_pos = following.get("pos", ())
    following_surface = following.get("surface", "")
    predicate = tokens[position + 2]
    predicate_pos = predicate.get("pos", ())
    predicate_surface = predicate.get("surface", "")
    if (len(following_pos) < 2 or tuple(following_pos[:2]) != ("助詞", "格助詞")
            or following_surface != "を" or not predicate_pos or predicate_pos[0] != "動詞"
            or not predicate_surface
            or not sentence[span[1]:].lstrip().startswith(following_surface)):
        return False
    after_particle = sentence[span[1] + len(following_surface):]
    if not after_particle.lstrip().startswith(predicate_surface):
        return False

    lemma = token.get("base_form") or token.get("lemma")
    if lemma not in noun_cache:
        noun_cache[lemma] = any(
            sense.get("gloss") and is_noun_sense(sense)
            for entry in dictionary.lookup_word(lemma)
            for sense in entry.get("senses", ())
        )
    return noun_cache[lemma]


def _is_short_kana_noun_inside_auxiliary_suffix(tokens, position, sentence, span):
    """Reject a short noun-shaped kana fragment inside an auxiliary+suffix run."""
    token = tokens[position]
    surface = token.get("surface", "")
    pos = token.get("pos", ())
    if (not pos or pos[0] != "名詞"
            or surface != (token.get("base_form") or token.get("lemma"))
            or not 1 <= len(surface) <= 2
            or not all("ぁ" <= char <= "ん" or "ァ" <= char <= "ン" or char == "ー"
                       for char in surface)
            or position == 0 or position + 1 >= len(tokens)
            or span[0] < 0):
        return False

    previous, following = tokens[position - 1], tokens[position + 1]
    previous_pos = previous.get("pos", ())
    following_pos = following.get("pos", ())
    return (
        previous_pos and previous_pos[0] == "助動詞"
        and following_pos and following_pos[0] == "接尾辞"
        and sentence[:span[0]].endswith(previous.get("surface", ""))
        and sentence[span[1]:].startswith(following.get("surface", ""))
    )


def _is_duplicated_do_prefix_verb(tokens, position, sentence, span):
    """Reject どける when Sudachi analyzes a duplicated ど as a prefix."""
    token = tokens[position]
    surface = token.get("surface", "")
    pos = token.get("pos", ())
    if (position == 0 or span[0] < 0 or (token.get("base_form") or token.get("lemma")) != "どける"
            or not pos or pos[0] != "動詞" or len(pos) < 6
            or not pos[5].startswith("連用形") or surface[:1] != "ど"
            or token.get("analysis_rule") or token.get("components")):
        return False

    previous = tokens[position - 1]
    previous_pos = previous.get("pos", ())
    previous_surface = previous.get("surface", "")
    if (not previous_pos or previous_pos[0] != "接頭辞" or previous_surface != "ど"
            or span[0] == 0 or sentence[span[0] - 1:span[0]] != previous_surface
            or sentence[span[0]:span[1]] != surface or position + 1 >= len(tokens)):
        return False

    following = tokens[position + 1]
    following_pos = following.get("pos", ())
    following_surface = following.get("surface", "")
    return (
        len(following_pos) > 1
        and tuple(following_pos[:2]) == ("助詞", "接続助詞")
        and following_surface == "て"
        and sentence[span[1]:].startswith(following_surface)
    )


class PotentialFormResolver:
    """Resolve analyzer-supported potentials only when no independent entry exists."""

    def __init__(self, dictionary, tokenizer):
        self.dictionary = dictionary
        self.tokenizer = tokenizer
        self.cache = {}

    def resolve(self, token, lemma):
        if not token.get("pos") or token["pos"][0] != "\u52d5\u8a5e" or token.get("components"):
            return None
        if lemma not in self.cache:
            self.cache[lemma] = self._resolve(lemma)
        return self.cache[lemma]

    def _resolve(self, lemma):
        if not lemma.endswith("\u308b"):
            return None
        entries = self.dictionary.lookup_word(lemma)
        glosses = [gloss.lower() for entry in entries for sense in entry["senses"]
                   for gloss in sense["gloss"]]
        if entries and (not glosses or any(not gloss.startswith("to be able to ") for gloss in glosses)):
            return None
        from src.steps.TokenizeStep.index import TOKENIZER_MODE, get_lemma_reading
        nodes = self.tokenizer.tokenize(lemma, TOKENIZER_MODE)
        if len(nodes) != 1 or nodes[0].dictionary_form() != lemma:
            return None
        base = nodes[0].normalized_form()
        endings = {"\u3046": "\u3048\u308b", "\u304f": "\u3051\u308b", "\u3050": "\u3052\u308b", "\u3059": "\u305b\u308b", "\u3064": "\u3066\u308b", "\u306c": "\u306d\u308b", "\u3076": "\u3079\u308b", "\u3080": "\u3081\u308b", "\u308b": "\u308c\u308b"}
        if not base or base[-1] not in endings or base[:-1] + endings[base[-1]] != lemma:
            return None
        entries = self.dictionary.lookup_word(base)
        if not entries:
            return None
        return base, get_lemma_reading(base)


class BuildWordStatsStep(PipelineStep):
    """Build word statistics and sentence mappings from merged token streams."""

    def __init__(self, merge_potential_forms=False, dictionary_path=None):
        self.merge_potential_forms = merge_potential_forms
        self.dictionary_path = dictionary_path
        self._processing_step = ProcessingStep.WORD_COLLECTION

    def process(self, artifact: Artifact) -> Artifact:
        needs_dictionary = self.merge_potential_forms or any(
            tuple(token.get("pos", ())[:2]) == ("名詞", "固有名詞")
            for sentence in artifact.data
            for token in sentence.tokens
        )
        dictionary = None
        if needs_dictionary:
            from src.steps.MergeTokensStep.index import get_jmdict
            dictionary = get_jmdict(self.dictionary_path)

        resolver = None
        if self.merge_potential_forms:
            from src.steps.TokenizeStep.index import get_tokenizer
            resolver = PotentialFormResolver(dictionary, get_tokenizer())
        word_data, segmented_sentences = build_word_stats(
            artifact.data,
            potential_resolver=resolver,
            progress_handler=self.progress,
            progress_interval=PROGRESS_INTERVAL,
            noun_dictionary=dictionary,
        )
        self.done(
            f"{len(word_data)} tokens and {len(segmented_sentences)} sentences collected."
        )
        return Artifact(word_data, sentences=segmented_sentences, tokenized_sentences=artifact.data)


def build_word_stats(
    tokenized_sentences: list[TokenizedSentence],
    progress_handler=None,
    word_data=None,
    segmented_sentences=None,
    progress_interval: int = 200,
    potential_resolver=None,
    noun_dictionary=None,
):
    """Aggregate merged tokens while retaining per-source index positions."""
    word_data = word_data or {}
    segmented_out = list(segmented_sentences) if segmented_sentences else []
    current_origin = None
    lemma_first_pos_in_file: dict[str, int] = {}
    token_index = 0
    reassigned_occurrences = {}
    usefulness_cache = {}
    dictionary_noun_cache = {}

    def update_source_indexes():
        if token_index == 0:
            return
        for lemma, first_pos in lemma_first_pos_in_file.items():
            ws = word_data[lemma]
            file_norm_pos = first_pos / token_index
            if lemma in LEXICAL_SOURCE_FORMS:
                if ws.source_indexes is None:
                    ws.source_indexes = {}
                ws.source_indexes[current_origin] = file_norm_pos
            ws.index = (ws.index * ws.index_count + file_norm_pos) / (ws.index_count + 1)
            ws.index_count += 1

    for index, tokenized_sentence in enumerate(tokenized_sentences, 1):
        if current_origin is not None and tokenized_sentence.origin != current_origin:
            update_source_indexes()
            lemma_first_pos_in_file = {}
            token_index = 0
        current_origin = tokenized_sentence.origin

        sentence_surfaces = {}
        sentence_spans = {}
        sentence_components = {}
        sentence_occurrences = {}
        cursor = 0
        for token_position, token in enumerate(tokenized_sentence.tokens):
            surface = token["surface"]
            # Align in order, allowing whitespace gaps but never guessing after failure.
            start = tokenized_sentence.text.find(surface, cursor) if cursor is not None and surface else -1
            if not surface:
                span = (-1, -1)
            elif start >= 0 and not tokenized_sentence.text[cursor:start].strip():
                span = (start, start + len(surface))
                cursor = span[1]
            else:
                span = (-1, -1)
                cursor = None
            previous_lemma = token.get("reassigned_from")
            if previous_lemma:
                count, tags = reassigned_occurrences.setdefault(previous_lemma, [0, set()])
                reassigned_occurrences[previous_lemma][0] = count + 1
                if tokenized_sentence.tag:
                    tags.add(tokenized_sentence.tag)
            lemma = token["base_form"] or token["lemma"]
            reading = token["reading"]
            if not lemma or not reading or token.get("grammar_reserved"):
                continue
            # Eligibility depends on these fields, not on source position or surface.
            allow_dictionary_noun = _is_case_marked_jmdict_noun(
                token, tokenized_sentence.tokens, token_position,
                tokenized_sentence.text, span, noun_dictionary, dictionary_noun_cache,
            )
            key = (lemma, tuple(token["pos"]), token.get("analysis_rule"), allow_dictionary_noun)
            useful = usefulness_cache.get(key)
            if useful is None:
                useful = not is_useless(token, allow_dictionary_noun=allow_dictionary_noun)
                usefulness_cache[key] = useful
            if (not useful or _is_duplicated_do_prefix_verb(
                    tokenized_sentence.tokens, token_position, tokenized_sentence.text, span)
                    or _is_short_kana_noun_inside_auxiliary_suffix(
                        tokenized_sentence.tokens, token_position, tokenized_sentence.text, span)):
                continue
            if _is_candidate_from_nonstandard_desu_ka_ending(
                    tokenized_sentence.tokens, token_position, tokenized_sentence.text, span):
                continue
            if potential_resolver:
                resolved = potential_resolver.resolve(token, lemma)
                if resolved:
                    lemma, reading = resolved

            token_index += 1
            lemma_first_pos_in_file.setdefault(lemma, token_index)
            sentence_surfaces[lemma] = token["surface"]
            sentence_spans[lemma] = span

            ws = word_data.get(lemma)
            if ws:
                ws.frequency += 1
            else:
                ws = WordStats(
                    0.0, 0, 1, 0.0, kata_to_hira(reading), "", set(), [],
                    lemma, token["pos"], invalid=False,
                )
                word_data[lemma] = ws
            if lemma in LEXICAL_SOURCE_FORMS:
                if ws.surface_forms is None:
                    ws.surface_forms = set()
                ws.surface_forms.add(surface)

            if token.get("dictionary_expression"):
                ws.dictionary_expression_occurrences += 1
            if token.get("analysis_rule") == "jmdict_verb_compound":
                ws.jmdict_verb_compound_occurrences += 1

            components = token_components(token)
            if (lemma == "おくる" and len(components) == 1
                    and components[0].lemma == "おくる"):
                context = _okuru_context(tokenized_sentence.tokens, token_position,
                                         tokenized_sentence.text, span)
                if context:
                    components = (replace(components[0], context=context),)
            # A sentence-initial しかし followed by a comma is strong evidence
            # for the discourse conjunction. Keep this source cue separate
            # from the original Sudachi POS and do not infer it on failed spans.
            if (lemma == surface == 'しかし' and len(components) == 1
                    and components[0].pos and components[0].pos[0] == '接続詞'
                    and span[0] >= 0
                    and not tokenized_sentence.text[:span[0]].strip(' 「『（(\t')
                    and tokenized_sentence.text[span[1]:].startswith('、')):
                components = (replace(components[0], context='initial_shikashi_comma'),)
            # Initial んだ can be an interjection even when Sudachi splits
            # it into a nominalizer and copula; do not treat it as explanatory.
            if (lemma == surface == 'んだ' and len(components) == 2
                    and span[0] >= 0
                    and not tokenized_sentence.text[:span[0]].strip(' 「『（(\t')):
                components = (replace(components[0], context='initial_nda'), components[1])
            # Predicate + はず + copula or sentence ending supports expectation,
            # unlike nominal uses such as 矢のはず. Preserve this per occurrence.
            if (lemma == surface == 'はず' and len(components) == 1
                    and components[0].pos and components[0].pos[0] == '名詞'
                    and span[0] >= 0 and token_position > 0):
                previous = tokenized_sentence.tokens[token_position - 1]
                following = (tokenized_sentence.tokens[token_position + 1]
                             if token_position + 1 < len(tokenized_sentence.tokens) else None)
                previous_pos = previous.get('pos', ())
                next_pos = following.get('pos', ()) if following else ()
                predicate = (previous_pos and (previous_pos[0] in {'動詞', '形容詞'}
                             or (previous_pos[0] == '助動詞' and previous.get('lemma') in {'た', 'ない', 'だ'})))
                ending = (following is None or (next_pos and next_pos[0] == '補助記号')
                          or (next_pos and next_pos[0] == '助動詞'
                              and following.get('lemma') in {'だ', 'です', 'じゃ'}))
                previous_surface = previous.get('surface', '')
                following_surface = following.get('surface', '') if following else ''
                source_aligned = (bool(previous_surface)
                                  and tokenized_sentence.text[:span[0]].rstrip().endswith(previous_surface)
                                  and (not following or bool(following_surface) and
                                       tokenized_sentence.text[span[1]:].lstrip().startswith(following_surface)))
                if predicate and ending and source_aligned:
                    components = (replace(components[0], context='predicate_hazu_expectation'),)
            # A lexical できた before 人 has source support for its
            # prenominal "fine character" sense. Other noun heads can be
            # ordinary past predicates and must not share its examples.
            if (lemma in {'できた', '出来た'} and len(components) == 2
                    and span[0] >= 0 and token_position + 1 < len(tokenized_sentence.tokens)):
                following = tokenized_sentence.tokens[token_position + 1]
                if (following.get('surface') == '人' and following.get('pos', ())[0] == '名詞'
                        and tokenized_sentence.text[span[1]:].lstrip().startswith('人')):
                    components = (replace(components[0], context='dekita_person'), components[1])
                elif (following.get('surface') in {'！', '!'}
                      and not tokenized_sentence.text[:span[0]].strip(' 「『（(\t')
                      and tokenized_sentence.text[span[1]:].lstrip().startswith(following['surface'])):
                    components = (replace(components[0], context='dekita_exclamation'), components[1])
            sentence_components[lemma] = components
            sentence_occurrences.setdefault(lemma, []).append((surface, span, components))
            ws.component_counts[components] = ws.component_counts.get(components, 0) + 1

            if tokenized_sentence.tag:
                ws.tags.add(tokenized_sentence.tag)

        # Keep every source line for low-quality fallback. Attachment ranks
        # lines passing the normal sentence checks ahead of these alternatives.
        segmented_out.append(
            SegmentedSentence(
                text=tokenized_sentence.text,
                tag=tokenized_sentence.tag,
                origin=tokenized_sentence.origin,
                lemma_surfaces=sentence_surfaces,
                lemma_spans=sentence_spans,
                lemma_components=sentence_components,
                lemma_occurrences=sentence_occurrences,
                source_index=index - 1,
            )
        )

        if progress_handler and index % progress_interval == 0 and index < len(tokenized_sentences):
            progress_handler(index, len(tokenized_sentences))

    update_source_indexes()
    for lemma, (count, tags) in reassigned_occurrences.items():
        if lemma in word_data:
            word_data[lemma].reassigned_occurrences += count
            word_data[lemma].reassigned_tags.update(tags)
    return word_data, segmented_out
