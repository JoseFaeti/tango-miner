# JLPT reference lists

- [Source and license](#source-and-license)
- [Contents](#contents)

## Source and license

These lists are adapted from [OpenJLPT](https://github.com/evanclan/OpenJLPT),
accessed 2026-11-29, distributed under
[CC BY-SA 4.0](https://creativecommons.org/licenses/by-sa/4.0/). OpenJLPT credits
Jonathan Waller's JLPT Resources for its level assignments. The files retain
only identifiers, vocabulary spellings and readings, and grammar patterns from
the original JSON. The JLPT does not publish official level lists; these are
community estimates.

## Contents

Each `vocab-n*.json` and `grammar-n*.json` file contains the reference entries
for one level. See [running](../../docs/usage/running.md) for how coverage is
calculated and its limitations.

Grammar rule bindings live in `src/grammar_rules/jlpt.json`, keyed by stable
rule ID. Each `point` combines a level and reference entry ID, for example
`N4:te-kureru`. Add a binding only after comparing meaning and supported forms.
Use `lemma`, `previous_surface`, or `surface_prefix` when the rule also matches
other constructions; these conditions are checked against the recorded source
span. Leave ambiguous meanings unassigned when the occurrence cannot distinguish
them. A point may have multiple bindings; coverage counts it once. An entry with
no binding remains in the level denominator.
