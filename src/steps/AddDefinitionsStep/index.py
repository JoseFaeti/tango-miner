import re
from pathlib import Path

from src.Artifact import Artifact
from src.CachePaths import CACHE_DIR
from src.PipelineStep import PipelineStep
from src.steps.MergeTokensStep.index import get_jmdict
from src.steps.ProcessingStep.index import ProcessingStep


class AddDefinitionsStep(PipelineStep):
    def __init__(self, on_definition_processed=None, debug=False, dictionary_path: str | Path | None = None, diagnostics=False):
        self.diagnostics = diagnostics
        self._processing_step = ProcessingStep.DEFINITIONS
        self.on_definition_processed = on_definition_processed
        self._debug = debug
        self.dictionary_path = dictionary_path


    def process(self, artifact: Artifact, debug=False) -> Artifact:
        data, total_valid, total_invalid = add_and_filter_for_definitions(artifact.data, self.progress, self.on_definition_processed, dictionary_path=self.dictionary_path, diagnostics=self.diagnostics)

        self.done(f'{total_valid} definitions found; {total_invalid} have no definition.')

        if self._debug:
            dump_invalid_words(data)

        return Artifact(data, sentences=artifact.sentences)


def add_and_filter_for_definitions(input: dict, progress_handler, on_definition_processed, dictionary_path: str | Path | None = None, diagnostics=False):
    total = len(input)
    kept = {}
    total_valid = 0
    total_invalid = 0

    progress_handler(0, total, 'Loading dictionary...')
    
    jmdict = get_jmdict(dictionary_path)

    # print(f'total words to process: {total}')
    # print(f'total words to look up: {len(words_to_lookup)}')
    # print(f'total cached words: {len(cached_results)}')

    for i, word in enumerate(input):
        stats = input[word]
        if stats.lexical_variants:
            definition, entry = _definitions_for_merged_variants(
                jmdict, word, stats, diagnostics=diagnostics
            )
        else:
            selection = jmdict.select_contextual_entry(word, stats.component_counts) if hasattr(jmdict, "select_contextual_entry") else None
            definition = jmdict.get_most_common_definition(word, component_counts=stats.component_counts)
            entry = jmdict.select_definition_entry(word, stats.component_counts) if diagnostics and hasattr(jmdict, "select_definition_entry") else None
            stats.definition_components = selection[1] if selection else None
        stats.selected_dictionary_entry = ({"ent_seq": entry.get("ent_seq"),
            "kanji": [k["form"] for k in entry.get("kanji", [])],
            "readings": [r["form"] for r in entry.get("reading", [])]} if isinstance(entry, dict) else None)
        stats.jmdict_definition = bool(definition)
        if not definition:
            stats.selected_dictionary_entry = None
        if not definition and stats.expression_definition:
            definition = stats.expression_definition
        if (not definition and stats.component_counts
                and word.endswith("る") and hasattr(jmdict, "get_potential_definition")):
            from src.steps.TokenizeStep.index import get_tokenizer
            definition = jmdict.get_potential_definition(word, stats.component_counts, get_tokenizer())
        
        if definition:
            total_valid += 1
        else:
            total_invalid += 1

        if on_definition_processed:
            on_definition_processed(word, definition)

        progress_handler(i, total, f'{i}/{total} {total_valid} definitions found')

        stats.definition = definition
        stats.needs_review = not stats.jmdict_definition and (stats.coverage_review or stats.expression_review or not bool(definition))
        kept[word] = stats

    return kept, total_valid, total_invalid


def _definitions_for_merged_variants(jmdict, word, stats, *, diagnostics):
    forms = [word, *sorted(stats.lexical_variants - {word})]
    definitions = []
    supported_components = set()
    has_contextual_selection = False
    selected_entry = None
    dictionary_ids = set(stats.dictionary_entry_ids or ())
    for form in forms:
        components = stats.variant_component_counts.get(form, {})
        if hasattr(jmdict, "lookup_word"):
            dictionary_ids.update(
                str(entry["ent_seq"]) for entry in jmdict.lookup_word(form)
                if entry.get("ent_seq") is not None
            )
        selection = (jmdict.select_contextual_entry(form, components)
                     if hasattr(jmdict, "select_contextual_entry") else None)
        if selection:
            has_contextual_selection = True
            supported_components.update(selection[1])
        else:
            supported_components.update(components)
        entry = (jmdict.select_definition_entry(form, components)
                 if diagnostics and hasattr(jmdict, "select_definition_entry") else None)
        if selected_entry is None and isinstance(entry, dict):
            selected_entry = entry
        definition = jmdict.get_most_common_definition(form, component_counts=components)
        if definition:
            definitions.append(definition)

    stats.dictionary_entry_ids = dictionary_ids
    stats.definition_components = supported_components if has_contextual_selection else None
    return _combine_dictionary_definitions(definitions), selected_entry


def _combine_dictionary_definitions(definitions):
    glosses = []
    seen = set()
    for definition in definitions:
        for line in definition.split("<br>"):
            line = re.sub(r"^\d+\.\s*", "", line.strip())
            if line and line not in seen:
                seen.add(line)
                glosses.append(line)
    if len(glosses) < 2:
        return glosses[0] if glosses else None
    return "<br>".join(f"{index}. {gloss}" for index, gloss in enumerate(glosses, 1))


def dump_invalid_words(word_data: dict):
    base_dir = CACHE_DIR / "debug"
    base_dir.mkdir(parents=True, exist_ok=True)

    output_path = base_dir / "invalid_words.txt"

    with output_path.open("w", encoding="utf-8") as f:
        for word, stats in word_data.items():
            if stats.needs_review or stats.invalid:
                f.write(f"{word}\t{stats.reading}\t{' '.join(sorted(stats.tags))}\n")

    print(f"Invalid words dumped to {output_path}")
