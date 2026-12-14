# ruff: noqa: N999 -- Follow the project module naming convention.
"""Collect verified dictionary contributions under the existing export names."""

from collections import Counter, defaultdict
from dataclasses import dataclass, replace

from src.DictionaryResolution import (
    CounterpartResolver,
    DirectResolver,
    Resolution,
    SourceContext,
    entry_id,
    reading_forms,
    spelling_characters,
    written_forms,
)
from src.JMDict import KANA_RE
from src.MeaningGroups import CardResolution, MeaningGroup, sentence_key
from src.steps.TokenizeStep.index import kata_to_hira


def dictionary_entries(dictionary, forms):
    return {entry_id(entry): entry for form in sorted(forms)
            for entry in dictionary.lookup_word(form) if any(s.get("gloss") for s in entry.get("senses", ()))}


def screen_candidates(dictionary, words):
    screened = {}
    anchor_forms = set()
    for word, stats in words.items():
        forms = stats.lexical_variants or {word}
        primary = dictionary_entries(dictionary, forms)
        if not primary:
            continue
        candidates = dict(primary)
        # A kanji lemma inferred from kana may hide other entries for the source reading.
        if any(spelling_characters(form) for form in forms):
            inferred_readings = {kata_to_hira(parts[0].reading) for parts in stats.component_counts
                                 if len(parts) == 1 and parts[0].reading
                                 and not spelling_characters(parts[0].surface)}
            candidates.update(dictionary_entries(dictionary, inferred_readings))
        if len(candidates) < 2:
            continue
        readings = {kata_to_hira(parts[0].reading) for parts in stats.component_counts
                    if len(parts) == 1 and parts[0].reading}
        unknown = any(len(parts) != 1 or not parts[0].reading for parts in stats.component_counts)
        if readings and not unknown and len(forms) == 1:
            possible = sum(any(reading_forms(entry, reading)[1] for reading in readings)
                           for entry in candidates.values())
            if possible < 2 and len(candidates) == len(primary):
                continue
        screened[word] = CandidateSet(primary, candidates)
        anchor_forms.update(form for entry in candidates.values() for form in written_forms(entry))
    return screened, anchor_forms


@dataclass(frozen=True)
class CandidateSet:
    primary: dict
    candidates: dict


@dataclass(frozen=True)
class Observation:
    surface: str
    components: tuple
    resolution: Resolution
    context_key: tuple | None


def records_for(sentence, word):
    records = sentence.lemma_occurrences.get(word)
    if records is not None:
        return records
    if word in sentence.lemma_surfaces:
        return [(sentence.lemma_surfaces[word], sentence.lemma_spans.get(word),
                 sentence.lemma_components.get(word))]
    return ()


def is_aligned(sentence, surface, span):
    return bool(span and 0 <= span[0] < span[1] and sentence.text[slice(*span)] == surface)


def resolve_cards(dictionary, words, sentences, tokenized, before, after, *, diagnostics=False):
    if not hasattr(dictionary, "lookup_word"):
        return {}
    screened, anchor_forms = screen_candidates(dictionary, words)
    if not screened:
        return {}

    raw_counts = Counter()
    observations = defaultdict(lambda: defaultdict(list))
    direct = DirectResolver(dictionary)
    context = CounterpartResolver(before, after)
    selection_cache = {}
    anchors = {form: dictionary_entries(dictionary, {form}) for form in sorted(anchor_forms)}
    relevant = screened.keys() | anchors.keys()
    for index, sentence in enumerate(sentences):
        relevant_here = (sentence.lemma_occurrences.keys() | sentence.lemma_surfaces.keys()) & relevant
        if not relevant_here:
            continue
        line = sentence_key(sentence, index)
        source = None
        line_anchors = defaultdict(list)
        for word in sorted(relevant_here):
            candidate = screened.get(word)
            for ordinal, (surface, span, components) in enumerate(records_for(sentence, word)):
                aligned = is_aligned(sentence, surface, span)
                components = components or ()
                written = aligned and bool(spelling_characters(surface))
                if candidate is None and not written:
                    continue
                entries = candidate.candidates if candidate else anchors[word]
                source_window = None
                if (candidate and KANA_RE.fullmatch(surface) and aligned and tokenized
                        and 0 <= line[1] < len(tokenized)):
                    original = tokenized[line[1]]
                    if original.origin == sentence.origin and original.text == sentence.text:
                        if source is None:
                            source = SourceContext(original)
                        source_window = source.window(span, components, 6, 4)
                        if source_window and len(surface) <= 2:
                            exclusion_reason = source.larger_dictionary_span_exclusion_reason(
                                span, components, dictionary
                            )
                            source_window = (*source_window, exclusion_reason)
                cache_key = word, surface, components, aligned, source_window
                selected = selection_cache.get(cache_key)
                if selected is None:
                    selected = direct.resolve(word, entries, surface, components, aligned=aligned,
                                              source_context=source_window)
                    selection_cache[cache_key] = selected
                key = None
                is_anchor = selected.source_spelling is not None and selected.confirmed is not None
                needs_context = (is_anchor
                                 or candidate and KANA_RE.fullmatch(surface)
                                 and selected.confirmed is None and selected.eligible and not selected.conflict)
                if needs_context and aligned and tokenized and 0 <= line[1] < len(tokenized):
                    original = tokenized[line[1]]
                    if original.origin == sentence.origin and original.text == sentence.text:
                        if source is None:
                            source = SourceContext(original)
                        key = source.key(span, components, context.before, context.after)
                if aligned and written:
                    line_anchors[span].append((key, selected))
                if candidate:
                    raw_counts[word] += 1
                    placement = (line, span if aligned else None, 0 if aligned else ordinal)
                    observations[word][placement].append(Observation(surface, components, selected, key))
        for alternatives in line_anchors.values():
            selected_ids = {result.confirmed.entry_id for _key, result in alternatives if result.confirmed}
            if len(selected_ids) != 1:
                continue
            chosen = next(iter(selected_ids))
            if any(chosen in dict(result.excluded) for _key, result in alternatives):
                continue
            for key, result in alternatives:
                if key is not None and result.source_spelling and result.confirmed:
                    context.index_match(key, result.confirmed)

    strategy_names = (direct.name, direct.source_context_name, context.name)
    return {word: consolidate(candidates, observations[word], direct.name, context, words[word], raw_counts[word],
                              diagnostics, strategy_names) for word, candidates in screened.items()}


def resolve_placement(records, candidates, direct_name, context):
    attempted = (direct_name,)
    if any(record.resolution.strategy == DirectResolver.source_context_name for record in records):
        attempted += (DirectResolver.source_context_name,)
    if any(record.resolution.conflict for record in records):
        return (), attempted, True
    direct_ids = {record.resolution.confirmed.entry_id for record in records if record.resolution.confirmed}
    if len(direct_ids) > 1:
        return (), attempted, True
    if direct_ids:
        entry = next(iter(direct_ids))
        contradicted = any(entry in dict(record.resolution.excluded) for record in records)
        if entry not in candidates.primary or contradicted:
            return (), attempted, True
        matches = [record.resolution for record in records if record.resolution.confirmed]
        if not common_senses(matches):
            return (), attempted, True
        return tuple(matches), attempted, False

    alternatives = [record for record in records if record.resolution.eligible and record.context_key is not None]
    if alternatives:
        attempted += (context.name,)
    inferred = [context.resolve(record.context_key, record.resolution) for record in alternatives]
    supported = [result for result in inferred if result.confirmed]
    ids = {result.confirmed.entry_id for result in supported}
    conflict = any(result.conflict for result in inferred) or len(ids) > 1 or bool(ids - candidates.primary.keys())
    if not conflict and ids:
        entry = next(iter(ids))
        conflict = (any(entry in dict(record.resolution.excluded) for record in records)
                    or not common_senses(supported))
    return tuple(supported) if not conflict else (), attempted, conflict


def common_senses(resolutions):
    return set.intersection(*({sense.key for sense in result.confirmed.senses} for result in resolutions))


def merge_senses(senses):
    unique = {}
    for sense in senses:
        key = sense.key
        if key in unique:
            prior = unique[key]
            spellings = tuple(sorted(set(prior.spellings) | set(sense.spellings)))
            canonical = min((prior, sense), key=lambda item: (item.order, item.glosses))
            sense = replace(canonical, spellings=spellings)
        unique[key] = sense
    return tuple(sorted(unique.values(), key=lambda sense: (sense.order, sense.key)))


def consolidate(candidates, observations, direct_name, context, stats, raw_count, diagnostics, strategy_names):
    counts = {name: {"attempted": 0, "confirmed": 0} for name in strategy_names}
    entries = {entry: {"confirmed": 0, "unconfirmed": 0, "excluded": 0, "exclusion_reasons": Counter()}
               for entry in sorted(candidates.candidates)}
    all_groups = {}
    assignments = defaultdict(list)
    details = [] if diagnostics else None
    readings = Counter()
    confirmed = conflicting = 0
    for (line, span, ordinal), records in sorted(observations.items(), key=lambda item: (
            item[0][0], item[0][1] or (-1, -1), item[0][2])):
        decisions, attempted, conflict = resolve_placement(records, candidates, direct_name, context)
        for name in attempted:
            counts[name]["attempted"] += 1
        conflicting += int(conflict)
        entry = decisions[0].confirmed.entry_id if decisions else None
        strategy = decisions[0].strategy if decisions else None
        if entry:
            confirmed += 1
            counts[strategy]["confirmed"] += 1
            shared = common_senses(decisions)
            senses = merge_senses(sense for result in decisions for sense in result.confirmed.senses
                                  if sense.key in shared)
            key = tuple(sorted(sense.key for sense in senses))
            group = all_groups.get(key)
            if group is None:
                group = all_groups[key] = MeaningGroup(senses)
            else:
                group.senses = merge_senses((*group.senses, *senses))
            group.entry_ids.add(entry)
            group.frequency += 1
            if span is not None:
                assignments[line].append((span, key))
            for reading in {kata_to_hira(record.components[0].reading) for record in records
                            if len(record.components) == 1 and record.components[0].reading}:
                readings[reading] += 1

        eligible = {match.entry_id for record in records for match in record.resolution.eligible}
        excluded = defaultdict(set)
        for record in records:
            for candidate, reason in record.resolution.excluded:
                excluded[candidate].add(reason)
        for candidate, audit in entries.items():
            status = "confirmed" if candidate == entry else "excluded" if candidate not in eligible else "unconfirmed"
            audit[status] += 1
            if status == "excluded":
                audit["exclusion_reasons"].update(excluded[candidate])
        if details is not None:
            details.append({"source": line[0], "line": line[1], "span": span,
                            "ordinal": ordinal if span is None else None,
                            "source_surfaces": sorted({r.surface for r in records}),
                            "inferred_forms": sorted({part.lemma for r in records for part in r.components}),
                            "confirmed": entry, "unconfirmed": sorted(eligible - {entry}),
                            "excluded": {key: sorted(excluded[key]) for key in sorted(excluded)
                                         if key not in eligible},
                            "strategy": strategy, "conflict": conflict})
    missing = max(0, stats.frequency - raw_count)
    total = len(observations) + missing
    for audit in entries.values():
        audit['unconfirmed'] += missing
    if readings:
        stats.reading = min(readings, key=lambda reading: (-readings[reading], reading))
    ordered = sorted(all_groups, key=lambda key: (-all_groups[key].frequency, all_groups[key].spellings,
                                                   sorted(all_groups[key].entry_ids), key))
    numbers = {key: number for number, key in enumerate(ordered, 1)}
    by_sentence = {line: tuple(sorted((span, numbers[key]) for span, key in spans))
                   for line, spans in assignments.items()}
    known_glosses = frozenset('; '.join(filter(None, sense['gloss']))
                              for candidate in candidates.candidates.values()
                              for sense in candidate['senses'] if sense.get('gloss'))
    return CardResolution(total, confirmed, conflicting, tuple(all_groups[key] for key in ordered),
                          counts, entries, by_sentence, details, known_glosses)
