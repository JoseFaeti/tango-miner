# ruff: noqa: N999 -- Preserve established public module names.
import re
from dataclasses import dataclass, field
from html import escape

from src.TokenProvenance import TokenComponent


@dataclass(frozen=True)
class Sentence:
    text: str
    tag: str
    origin: str
    surface_form: str
    span: tuple[int, int] | None = None

    def __str__(self) -> str:
        return f'{self.text}'#' [{self.tag}][{self.origin}][{self.surface_form}]'

    def to_html(self) -> str:
        if self.span is not None:
            start, end = self.span
            if 0 <= start <= end <= len(self.text) and self.text[start:end] == self.surface_form:
                text = (escape(self.text[:start]) + "<span class='highlight'>"
                        + escape(self.text[start:end]) + "</span>" + escape(self.text[end:]))
            else:
                text = escape(self.text)
        else:
            text = escape(self.text)
            pattern = re.escape(escape(self.surface_form))
            text = re.sub(pattern, lambda m: "<span class='highlight'>" + m.group(0) + "</span>", text, count=1)

        return f"{text}<br><span class='tag sentence-tag'>{escape(self.tag)}</span>"

@dataclass(slots=True)
class WordStats:
    index: float       # running mean of normalized position (0=start, 1=end)
    index_count: int   # number of files that have contributed to index
    frequency: int
    score: float
    reading: str
    definition: str
    tags: set[str]
    sentences: list[Sentence]
    lemma: str
    pos: tuple[str, ...]
    invalid: bool
    component_counts: dict[tuple[TokenComponent, ...], int] = field(default_factory=dict)
    definition_components: set[tuple[TokenComponent, ...]] | None = None
    selected_dictionary_entry: dict | None = None
    needs_review: bool = False
    jmdict_definition: bool = False
    reassigned_occurrences: int = 0
    reassigned_tags: set[str] = field(default_factory=set)
    scoring_tag_count: int | None = None
    dictionary_expression_occurrences: int = 0
    coverage_review: bool = False
    example_review: bool = False
    expression_definition: str = ""
    expression_review: bool = False
    jmdict_verb_compound_occurrences: int = 0
    source_indexes: dict | None = None
    surface_forms: set[str] | None = None
    lexical_variants: set[str] | None = None
    identity_aliases: set[str] | None = None
    variant_component_counts: dict | None = None
    variant_pos: dict | None = None
    dictionary_entry_ids: set[str] | None = None
