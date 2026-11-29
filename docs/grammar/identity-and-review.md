# Identity and review

- [Identity and recovery](#identity-and-recovery)

## Identity and recovery

[Grammar documentation](README.md)

Grammar rules expose JLPT reference bindings independently of their Anki
expressions. Maintain the reviewed bindings in
[`src/grammar_rules/jlpt.json`](../../src/grammar_rules/jlpt.json) using the
[reference-list guidance](../../data/jlpt/README.md#contents). A rule can map
to several points, but grouped or ambiguous forms need source evidence before a
specific point is counted. Unmapped points remain in the coverage denominator.

After dictionary definition lookup, a lexical candidate is recovered into a
registered grammar identity only when its exact form matches an expression or
reading alternative (ignoring attachment markers) and its complete gloss set
matches that rule. Gloss order, sense numbering and case are ignored; extra or
different glosses and ambiguous rule matches prevent recovery. This conservative
check does not infer paraphrases. Recovery runs only with grammar enabled, after
lexical frequency filtering; it combines counts, tags and component evidence
and remaps sentence occurrences before scoring. Index means combine the stored
source contributions; sources shared by both candidates are not deduplicated.

The distinct Expression is the Anki identity. A new card participates in the
existing preview and confirmation flow. If a note with that exact expression
already exists in the configured deck/model, the normal plan refreshes its
Meaning, Frequency and Score from the current grammar card. This overwrites any
manual edits in those three fields; Reading, Index, Sentence and other tags are
preserved. A duplicate current identity is reported as a conflict and left
untouched. When the card is present
in the current output, the plan removes the old synthetic `grammar` tag unless
`grammar` is an actual input source tag. New cards receive only source tags. The plan lists it under `retained_existing_grammar`.
The identity is also protected from pruning in later runs where the stage is
disabled or no occurrence is found. With pruning enabled, a lexical note that disappears from the output can be
planned for deletion; review the entire plan before approving it. Grammar settings
do not enable Anki or disable other planned updates. Review the complete Anki plan before applying it.

Grammar identities use `〜` as an attachment marker, for example `〜ている`.
The marker does not guarantee uniqueness against vocabulary expressions; the
pipeline rejects collisions. For an existing suffix-style note, an Anki plan
renames its Expression in place when the current card exists, there is exactly
one old note, and no note already has the new identity. Meaning, Frequency and
Score are refreshed in the same plan; other fields, custom tags and scheduling
remain intact. The existing synthetic-tag cleanup applies.
When both identities exist or multiple old notes share an identity, the plan
records `grammar_migration_conflicts` and leaves them untouched. Both old and
new identities are protected from pruning, including when grammar is disabled.
Plans still require the normal approval before any Anki mutation.
The shared grammar stage collects all registered rules in one pass; the output
card stage adds its cards before scoring. Each matcher and its metadata live in
`src/grammar_rules/rules/<point>/index.py`, which exports a nonempty `RULES`
tuple. The registry discovers these modules automatically, checks for duplicate
IDs and expressions, and derives the Anki protection sets from their expressions.
Add the corresponding `test_index.py` and document the point. An expression is
a stable Anki identity; changing it requires an explicit migration.

Rules run in ascending `order`, with IDs breaking ties. Existing rules retain
their previous sequence through explicit order values; new rules default to
running afterward. If an overlap requires a different order, set `order` on the
new rule and test the interaction. Some rules share match helpers or require
special precedence handling, so a point can still require changes elsewhere.

For a bounded proposal-review sample from an existing historical diagnostic archive
(new runs no longer create these proposals):

    python -X utf8 -m src.GrammarReview --input runs/example-run/grammar-shadow.jsonl --output checks/grammar-review.jsonl --per-stratum 5

The sampler streams the archive and deterministically selects up to the limit
per construction and evidence combination. Rows include stratum population,
source text, tokens, proposal, and empty human-review fields. They are
proposal-selected and stratified, not a representative sentence sample; they
cannot measure missed grammar or corpus-wide accuracy. Their contents may be
private. Do not use the same examples for both rule design and independent
evaluation.

