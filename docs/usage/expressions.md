# Expression matching

[Contents](../usage-reference.md)

- [Lexical deduplication](#lexical-deduplication)

The pipeline checks raw Sudachi tokens against the curated
[`data/expressions.json`](../../data/expressions.json) inventory before grammar
reservation. The initial entries were selected from the
[OpenMWE idiom corpus](https://github.com/nlp-waseda/OpenMWE), which distinguishes
literal from idiomatic examples. Each entry links to a separate reference for
its meaning; its English gloss was written for this project. The corpus's
redistribution terms are included in [OPENMWE-LICENSE.txt](../../data/OPENMWE-LICENSE.txt).

The adjective entries were separately researched using the references linked
in their records. Additional eye-related expressions and 顎が外れる were
selected from the idiom references linked in their records. These surface
patterns can also have literal uses. The list is deliberately extensible and
is not an exhaustive idiom dictionary.
目をそらす (めをそらす) is recognized in both kana and 逸らす spellings,
including inflected and causative forms. It can describe shifting one's gaze or
avoiding a problem; literal and figurative matches retain the usual review flag.
The expression is in the tested JMdict snapshot, while the inventory captures
inflected source spans that do not match its dictionary form.
命をつなぐ is also recognized, including inflected and 繋ぐ spellings;
its context may refer to sustaining life or continuing life across generations.
痛い目を見る (いたいめをみる) is recognized with 見る and みる inflections,
including 痛い目を見て. Its gloss covers unpleasant experiences, suffering
consequences and learning the hard way. The existing boundary recovery matches
the multi-token 痛い目 prefix; component candidates remain eligible and the
expression retains the usual literal-use review flag.
The canonical spelling and reading of each inventory entry are checked against
the tested JMdict snapshot. 命をつなぐ is present in that snapshot; its inventory
entry also captures inflected occurrences while preserving component candidates.
Absence from that snapshot does not prove that
all spellings or synonymous expressions are absent from every JMdict edition.
Run `python scripts/inspect_expression_coverage.py` to inspect current inventory
coverage, or pass a UTF-8 file with one candidate per line. The script checks
exact written and composed-reading lookups and prints raw tokens as JSON; it
does not decide whether a dictionary sense is equivalent.
Run summaries record the inventory file's SHA-256 alongside the other
dependency identities.

Entries specify the canonical identity, reading, meaning, noun and predicate
spelling variants, predicate class, particle and meaning reference. For
compatibility, the JSON fields are named `verb` and `verb_class` even for
adjectives. Matching normally uses aligned, contiguous noun, optional listed
particle and predicate tokens. For entries with が or を, the matcher also
recognizes substitution by は or も; for に, it recognizes には and にも.
These variants can be literal and remain review candidates. The diagnostic
`omitted_particle` flag is false when は or も replaces the inventory particle.
Sudachi's lemma supports
ordinary conjugation, auxiliary chains, ichidan ら抜き potentials and selected
godan potential and contracted causative forms, as well as i-adjective past,
negative, conditional and connective forms. When Sudachi combines or
misreads the parts, source-aligned fallbacks check generated inflected surfaces
and reanalyze the predicate fragment at complete raw-token boundaries, selecting
the longer supported span when both methods match. The highlighted
occurrence includes consecutive inflectional auxiliaries and a following
connective て, で or ば. Matching
does not infer arbitrary changes to word order, inserted modifiers, all analyzer
segmentation errors, or every colloquial contraction. Particle omission and
inflection are not proof of an idiomatic meaning.
The fallback also retains merged continuative stems, which can coincide with
independent nouns such as 筆入れ; both analyses remain available for review.

Matched expressions are added as separate candidates with their raw components,
surface span, counts and source tags. Component words and grammar matches stay
eligible, including overlapping constructions such as 〜ている. This avoids
assigning a potentially literal occurrence exclusively to the expression. An
existing lexical candidate with the same identity retains its existing
occurrences; additional nonoverlapping matches are added without double-counting.
The normal frequency and source thresholds apply. The
inventory's gloss is used only if JMdict does not supply a definition.

Because the matcher cannot reliably distinguish idiomatic and literal uses,
inventory candidates are marked for review and written to `.dropped.csv`, with
`expression_may_be_literal` in optional candidate diagnostics. They are not
automatically added to Anki. Their position uses raw eligible token positions;
other lexical candidates use merged token positions. Source components are
retained for example selection. With occurrence diagnostics enabled,
`expression-occurrences.jsonl` records each pre-filter expression match, its
source span, omitted-particle flag, matching rule and raw components; the existing
`occurrences.jsonl` describes the ordinary merged token stream. A count is a
surface-pattern count, not an estimate of idiomatic precision.

## Lexical deduplication

The lexical deduplication step currently merges only 途端 and 途端に.
In this construction, the に is optional, so both forms share the 途端
learning identity. The merge runs before frequency filtering and combines
occurrences, unique source positions and tags, examples, and component
evidence. Overlapping matches at the same source position count once. Observed
surface forms, the original lexical variants and their JMdict entry IDs remain
available in candidate diagnostics; definitions from both variants are retained.

If Anki contains only a 途端に note and the merged candidate is exportable,
its Expression is renamed in place to 途端, preserving its note identity and
review history. The configured alias remains attached to a 途端 candidate even
when no 途端に candidate appears in the current corpus, so an existing alias
note can still be protected and migrated. If both identities exist, multiple
途端に notes exist, or the candidate needs review, the Anki plan reports a
lexical migration conflict and leaves the existing notes untouched.
