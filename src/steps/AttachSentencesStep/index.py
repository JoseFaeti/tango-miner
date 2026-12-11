import heapq
from bisect import bisect_right
from collections import defaultdict
from itertools import count

from src.Artifact import Artifact
from src.MeaningGroups import sentence_key
from src.PipelineStep import PipelineStep
from src.RunConfig import SentencesConfig
from src.SegmentedSentence import SegmentedSentence as SegmentedSentence  # noqa: PLC0414 - compatibility export
from src.steps.ProcessingStep.index import ProcessingStep
from src.steps.TokenizeStep.index import is_valid_sentence
from src.WordStats import Sentence
from src.WordStats import WordStats as WordStats  # noqa: PLC0414 - compatibility export

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

# Backward-compatible defaults for direct callers of this module.
MAX_SENTENCES = SentencesConfig().max_sentences
GLOBAL_AVERAGE_SCORE = 3000  # Used only by the standalone percentile helper.


# ---------------------------------------------------------------------------
# Pipeline step
# ---------------------------------------------------------------------------

class AttachSentencesStep(PipelineStep):
    def __init__(self, config: SentencesConfig | None = None):
        self.config = config if config is not None else SentencesConfig()
        self._processing_step = ProcessingStep.SENTENCES


    def process(self, artifact: Artifact) -> Artifact:
        attach_sentences(
            artifact.data,
            artifact.sentences,
            self.progress,
            config=self.config,
        )

        self.done(f"{sum(len(sentences) for word in artifact.data for sentences in word)} sentences added.")

        return artifact


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _is_japanese_char(c: str) -> bool:
    o = ord(c)
    return (
        0x3040 <= o <= 0x309F or
        0x30A0 <= o <= 0x30FF or
        0x4E00 <= o <= 0x9FFF
    )


def _percentile(values, p=0.9):
    s = sorted(values)
    if not s:
        return GLOBAL_AVERAGE_SCORE
    return s[min(int(len(s) * p), len(s) - 1)]


def _supported_occurrence(seg, lemma, stats):
    """Select an occurrence compatible with the definition, preserving legacy inputs."""
    occurrences = seg.lemma_occurrences.get(lemma)
    if occurrences is None:
        occurrences = [(seg.lemma_surfaces[lemma], seg.lemma_spans.get(lemma),
                        seg.lemma_components.get(lemma))]
    for surface, span, components in occurrences:
        if stats.definition_components is None or components in stats.definition_components:
            return surface, span
    return None


# ---------------------------------------------------------------------------
# Core pipeline
# ---------------------------------------------------------------------------

def attach_sentences(word_data, segmented_sentences, progress_handler=None, config: SentencesConfig | None = None):
    config = config if config is not None else SentencesConfig()
    total = len(segmented_sentences)

    if not word_data or not segmented_sentences:
        return

    max_score = max(ws.score for ws in word_data.values())

    candidates = defaultdict(dict)
    meaning_examples = defaultdict(dict)
    counter = count()

    word_get = word_data.get

    for i, seg in enumerate(segmented_sentences):
        if progress_handler and (i % 1000 == 0):
            progress_handler(i, total) #, f"{i}/{total} sentences")

        lemma_surfaces = seg.lemma_surfaces

        # ------------------------------------------------------------
        # PHASE 1: sentence stats (single pass)
        # ------------------------------------------------------------
        scores = []
        unknown_count = 0

        for lemma in lemma_surfaces:
            ws = word_get(lemma)
            if ws is None:
                unknown_count += 1
            else:
                scores.append(ws.score)

        # Don't skip sentences with no scored tokens — they still contain
        # the target word and may be the only available sentence for it.
        # Use worst-case defaults so they rank below quality sentences.
        if scores:
            mean = sum(scores) / len(scores)
            variance = sum((x - mean) ** 2 for x in scores) / len(scores)
            sorted_scores = sorted(scores)
        else:
            mean = 0.0
            variance = 0.0
            sorted_scores = []

        # ------------------------------------------------------------
        # PHASE 2: sentence-level penalties (once per sentence)
        # ------------------------------------------------------------
        text = seg.text
        low_quality = not is_valid_sentence(text)

        penalty = _sentence_penalty_fast(
            text,
            scores,
            unknown_count,
            variance,
            config=config,
        )

        sentence_quality = _sentence_quality_penalty_fast(text)
        base_penalty = penalty + sentence_quality

        total_tokens = len(scores) + unknown_count
        if total_tokens == 0:
            continue

        # ------------------------------------------------------------
        # PHASE 3: per-lemma scoring (optimized)
        # ------------------------------------------------------------
        for lemma, surface in lemma_surfaces.items():
            ws = word_get(lemma)
            if ws is None:
                continue
            resolution = ws.dictionary_resolution
            if resolution is not None:
                meanings = resolution.example_assignments.get(sentence_key(seg, i), ())
                if not meanings:
                    continue
                span = meanings[0][0]
                surface = text[slice(*span)]
            else:
                meanings = ()
                occurrence = _supported_occurrence(seg, lemma, ws)
                if occurrence is None:
                    continue
                surface, span = occurrence

            # Fraction of sentence words that score harder than this word [0, 1]
            too_hard = len(sorted_scores) - bisect_right(sorted_scores, ws.score)

            # Symmetric distance: penalize sentences both harder AND easier than the word
            lemma_adjustment = abs(mean - ws.score) / max_score if max_score else 0.0

            fitness = (
                base_penalty
                + lemma_adjustment * config.difficulty_weight
                + (too_hard / total_tokens) * config.too_hard_word_penalty
            )

            sentence = Sentence(
                text = seg.text,
                tag = seg.tag,
                origin = seg.origin,
                surface_form = surface,
                span = span,
                meaning_spans=tuple((number, placement) for placement, number in meanings),
            )

            key = _sentence_dedupe_key_fast(text)
            if meanings:
                bucket = meaning_examples[lemma]
                item = ((low_quality, fitness, sentence.text, str(sentence.origin), sentence.meaning_spans), sentence)
                for number in {number for _placement, number in meanings}:
                    best_by_text = bucket.setdefault(number, {})
                    previous = best_by_text.get(key)
                    if previous is None or item[0] < previous[0]:
                        best_by_text[key] = item
                continue
            bucket = candidates[lemma]

            existing = bucket.get(key)
            item = ((low_quality, fitness), next(counter), sentence)

            if existing is None or item[0] < existing[0]:
                bucket[key] = item

    # ------------------------------------------------------------
    # FINALIZE — primary pass
    # ------------------------------------------------------------
    for lemma, bucket in candidates.items():
        ws = word_get(lemma)
        if not ws:
            continue

        best = heapq.nsmallest(config.max_sentences, bucket.values(), key=lambda x: x[0])
        ws.sentences = [b[2] for b in best]

    # ------------------------------------------------------------
    for lemma, ws in word_data.items():
        if ws.dictionary_resolution is not None:
            ws.sentences = select_meaning_examples(meaning_examples.get(lemma, {}), config.max_sentences)

    # FALLBACK — fill the configured limit when distinct examples exist.
    # Prefer examples compatible with the selected definition, then use
    # component-conflicting examples as a last resort and flag them for review.
    # ------------------------------------------------------------
    words_needing_fallback = {
        lemma
        for lemma, ws in word_data.items()
        if ws.dictionary_resolution is None and len(ws.sentences) < config.max_sentences
    }

    if words_needing_fallback:
        fallback_pool = defaultdict(dict)
        conflicting_pool = defaultdict(dict)
        attached_keys = {
            lemma: {_sentence_dedupe_key_fast(sentence.text) for sentence in word_get(lemma).sentences}
            for lemma in words_needing_fallback
        }

        for seg in segmented_sentences:
            for lemma in seg.lemma_surfaces:
                if lemma not in words_needing_fallback:
                    continue

                ws = word_get(lemma)
                if ws is None:
                    continue
                occurrence = _supported_occurrence(seg, lemma, ws)
                compatible = occurrence is not None
                if compatible:
                    surface, span = occurrence
                else:
                    occurrences = seg.lemma_occurrences.get(lemma)
                    if occurrences:
                        surface, span, _components = occurrences[0]
                    else:
                        surface = seg.lemma_surfaces[lemma]
                        span = seg.lemma_spans.get(lemma)

                sentence = Sentence(
                    text = seg.text,
                    tag = seg.tag,
                    origin = seg.origin,
                    surface_form = surface,
                    span = span
                )

                key = _sentence_dedupe_key_fast(sentence.text)
                if key in attached_keys[lemma]:
                    continue
                pool = fallback_pool if compatible else conflicting_pool
                pool[lemma].setdefault(key, sentence)

        for lemma in words_needing_fallback:
            ws = word_get(lemma)
            if ws is None:
                continue

            needed = config.max_sentences - len(ws.sentences)
            if needed <= 0:
                continue

            already = attached_keys[lemma]
            # Use conflicting analyses only when they complete the full quota.
            available_keys = already.union(fallback_pool[lemma], conflicting_pool[lemma])
            can_fill_limit = len(available_keys) >= config.max_sentences
            for pool, is_conflicting in ((fallback_pool[lemma], False), (conflicting_pool[lemma], True)):
                if is_conflicting and not can_fill_limit:
                    break
                for key, sentence in pool.items():
                    if needed <= 0:
                        break
                    if key in already:
                        continue
                    ws.sentences.append(sentence)
                    already.add(key)
                    needed -= 1
                    if is_conflicting:
                        ws.example_review = True
                        if not ws.jmdict_definition:
                            ws.needs_review = True

    # Keep one source-backed review example when no compatible example exists,
    # even if the source does not contain enough distinct lines to fill the limit.
    missing = {lemma for lemma, ws in word_data.items()
               if not ws.sentences and ws.definition_components is not None and ws.dictionary_resolution is None}
    if missing:
        for seg in segmented_sentences:
            for lemma in missing.intersection(seg.lemma_surfaces):
                ws = word_get(lemma)
                occurrences = seg.lemma_occurrences.get(lemma)
                if occurrences:
                    surface, span, _components = occurrences[0]
                else:
                    surface = seg.lemma_surfaces[lemma]
                    span = seg.lemma_spans.get(lemma)
                ws.sentences = [Sentence(seg.text, seg.tag, seg.origin, surface, span)]
                if not ws.jmdict_definition:
                    ws.needs_review = True
                ws.example_review = True
                missing.remove(lemma)
            if not missing:
                break


# ---------------------------------------------------------------------------
# Penalties
# ---------------------------------------------------------------------------

def select_meaning_examples(groups, limit):
    selected = {}
    represented = set()
    for number, bucket in sorted(groups.items()):
        if number in represented:
            continue
        choices = ((rank, key, sentence) for key, (rank, sentence) in bucket.items() if key not in selected)
        best = min(choices, default=None)
        if best:
            _rank, key, sentence = best
            selected[key] = sentence
            represented.update(group for group, _span in sentence.meaning_spans)
        if len(selected) == limit:
            return list(selected.values())
    remaining = sorted(((rank, key, sentence) for bucket in groups.values()
                        for key, (rank, sentence) in bucket.items()), key=lambda item: item[:2])
    for _rank, key, sentence in remaining:
        selected.setdefault(key, sentence)
        if len(selected) == limit:
            break
    return list(selected.values())


def _sentence_penalty_fast(text, scores, unknown_count, variance, config: SentencesConfig | None = None):
    config = config if config is not None else SentencesConfig()
    penalty = 0.0

    total_tokens = len(scores) + unknown_count
    if total_tokens == 0:
        return 0.0

    penalty += variance / config.variance_divisor
    penalty += (unknown_count / total_tokens) * config.unknown_word_penalty
    penalty += abs(len(text) - config.ideal_length) / config.length_divisor

    if len(scores) < config.min_word_count:
        penalty += (config.min_word_count - len(scores)) * config.short_sentence_penalty

    return penalty


def _sentence_quality_penalty_fast(text):
    penalty = 0.0

    penalty += text.count("[...]") * 0.25
    penalty += text.count("「") * 0.05

    visible = 0
    jp = 0

    for c in text:
        if c.isspace():
            continue
        visible += 1
        if _is_japanese_char(c):
            jp += 1

    if visible:
        penalty += 1 - (jp / visible)

    if not text.endswith(("。", "！", "？")):
        penalty += 0.5

    return penalty


# ---------------------------------------------------------------------------
# Dedup key
# ---------------------------------------------------------------------------

def _sentence_dedupe_key_fast(text: str) -> str:
    if ">" not in text:
        return text

    _prefix, body = text.split(">", 1)

    if body and any("\u4e00" <= c <= "\u9fff" for c in body):
        return body.strip()

    return text
