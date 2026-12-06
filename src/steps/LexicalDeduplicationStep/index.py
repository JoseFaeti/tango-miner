from collections import defaultdict

from src.Artifact import Artifact
from src.PipelineStep import PipelineStep
from src.steps.ProcessingStep.index import ProcessingStep

LEXICAL_MERGES = {"途端": ("途端に",)}
LEXICAL_SOURCE_FORMS = frozenset(
    form for canonical, aliases in LEXICAL_MERGES.items()
    for form in (canonical, *aliases)
)


class LexicalDeduplicationStep(PipelineStep):
    """Merge explicitly equivalent lexical identities before frequency filtering."""

    def __init__(self):
        self._processing_step = ProcessingStep.WORD_COLLECTION

    def process(self, artifact: Artifact) -> Artifact:
        merges = deduplicate_lexical_candidates(artifact.data, artifact.sentences)
        self.done(f"{merges} lexical variant groups merged.")
        return artifact


def deduplicate_lexical_candidates(words, sentences):
    """Apply the bounded lexical merge inventory and remap sentence evidence."""
    merge_count = 0
    for canonical, aliases in LEXICAL_MERGES.items():
        present = [form for form in (canonical, *aliases) if form in words]
        if not present:
            continue

        canonical_stats = words.get(canonical, words[present[0]])
        if not any(alias in present for alias in aliases):
            canonical_stats.identity_aliases = set(aliases)
            continue

        source_stats = {form: words[form] for form in present}
        _merge_stats(canonical, canonical_stats, source_stats)
        canonical_stats.identity_aliases = set(aliases)
        _remap_sentences(canonical, set(present), sentences, canonical_stats)

        words[canonical] = canonical_stats
        for alias in aliases:
            words.pop(alias, None)
        merge_count += 1
    return merge_count


def _merge_stats(canonical, target, members):
    variants = set(members)
    member_component_counts = {
        form: dict(stats.component_counts) for form, stats in members.items()
    }
    member_pos = {form: stats.pos for form, stats in members.items()}
    member_source_indexes = {
        form: dict(stats.source_indexes or {}) for form, stats in members.items()
    }
    member_positions = {
        form: (stats.index, stats.index_count) for form, stats in members.items()
    }
    target.lexical_variants = variants
    target.variant_component_counts = member_component_counts
    target.variant_pos = member_pos

    source_indexes = {}
    for form in members:
        for origin, position in member_source_indexes[form].items():
            source_indexes[origin] = min(position, source_indexes.get(origin, position))
    target.source_indexes = source_indexes
    target.index_count = len(source_indexes)
    if source_indexes:
        target.index = sum(source_indexes.values()) / len(source_indexes)
    else:
        weighted = [position for position in member_positions.values() if position[1]]
        total_sources = sum(count for _, count in weighted)
        target.index = (sum(index * count for index, count in weighted) / total_sources
                        if total_sources else target.index)
        target.index_count = total_sources

    target.frequency = sum(stats.frequency for stats in members.values())
    target.tags = set().union(*(stats.tags for stats in members.values()))
    target.reassigned_tags = set().union(*(stats.reassigned_tags for stats in members.values()))
    target.surface_forms = set().union(
        *(stats.surface_forms or set() for stats in members.values())
    )
    target.dictionary_entry_ids = set().union(
        *(stats.dictionary_entry_ids or set() for stats in members.values())
    )
    target.component_counts = defaultdict(int)
    for counts in member_component_counts.values():
        for components, count in counts.items():
            target.component_counts[components] += count
    target.component_counts = dict(target.component_counts)
    target.reassigned_occurrences = sum(stats.reassigned_occurrences for stats in members.values())
    target.dictionary_expression_occurrences = sum(
        stats.dictionary_expression_occurrences for stats in members.values()
    )
    target.jmdict_verb_compound_occurrences = sum(
        stats.jmdict_verb_compound_occurrences for stats in members.values()
    )
    target.invalid = all(stats.invalid for stats in members.values())
    target.needs_review = any(stats.needs_review for stats in members.values())
    target.coverage_review = any(stats.coverage_review for stats in members.values())
    target.example_review = any(stats.example_review for stats in members.values())
    target.expression_review = any(stats.expression_review for stats in members.values())
    target.jmdict_definition = any(stats.jmdict_definition for stats in members.values())
    target.expression_definition = _combine_text(
        stats.expression_definition for stats in members.values()
    )
    target.lemma = canonical
    if canonical not in members and target.reading.endswith("に"):
        target.reading = target.reading[:-1]


def _remap_sentences(canonical, forms, sentences, stats):
    merged_frequency = 0
    component_counts = defaultdict(int)
    surface_forms = set(stats.surface_forms or ())
    for sentence in sentences:
        records = []
        for form in sorted(forms):
            occurrences = sentence.lemma_occurrences.get(form)
            if occurrences is None and form in sentence.lemma_surfaces:
                occurrences = [(
                    sentence.lemma_surfaces[form],
                    sentence.lemma_spans.get(form, (-1, -1)),
                    sentence.lemma_components.get(form),
                )]
            records.extend(occurrences or ())
            if form != canonical:
                sentence.lemma_surfaces.pop(form, None)
                sentence.lemma_spans.pop(form, None)
                sentence.lemma_components.pop(form, None)
                sentence.lemma_occurrences.pop(form, None)

        if not records:
            continue

        aligned = defaultdict(list)
        unaligned = []
        for record in records:
            surface, span, components = record
            surface_forms.add(surface)
            if span and span[0] >= 0 and span[1] > span[0]:
                aligned[span[0]].append(record)
            else:
                unaligned.append(record)

        remapped = []
        for same_start in aligned.values():
            representative = max(same_start, key=lambda item: item[1][1] - item[1][0])
            surface, span, _ = representative
            component_options = set()
            for _surface, _span, components in same_start:
                component_options.add(components)
            remapped.extend(
                (surface, span, components)
                for components in sorted(component_options, key=repr)
            )
            merged_frequency += 1
        remapped.extend(unaligned)
        merged_frequency += len(unaligned)

        for _surface, _span, components in remapped:
            if components is not None:
                component_counts[components] += 1
        if remapped:
            remapped.sort(key=lambda item: item[1][0] if item[1] else -1)
            surface, span, components = remapped[0]
            sentence.lemma_surfaces[canonical] = surface
            sentence.lemma_spans[canonical] = span
            sentence.lemma_components[canonical] = components
            sentence.lemma_occurrences[canonical] = remapped

    if merged_frequency:
        stats.frequency = merged_frequency
        stats.component_counts = dict(component_counts)
    elif stats.frequency == 0:
        stats.component_counts = {}
    stats.surface_forms = surface_forms


def _combine_text(values):
    result = []
    seen = set()
    for value in values:
        for line in (value or "").split("<br>"):
            line = line.strip()
            if line and line not in seen:
                seen.add(line)
                result.append(line)
    return "<br>".join(result)
