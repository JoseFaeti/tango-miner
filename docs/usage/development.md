# Development

[Contents](../usage-reference.md)

## Contents

- [Worker GitHub authentication](worker-github-auth.md)
- [JMdict test baseline](#jmdict-test-baseline)
- [Performance optimization](#performance-optimization)
- [Agent command modules](#agent-command-modules)
- [Tests](#tests)
- [Pipeline performance measurements](#pipeline-performance-measurements)

Example selection ranks sentences that meet the normal quality checks ahead of
short, long, or otherwise low-quality source lines, but retains those lines as
fallbacks. Lines containing the Unicode replacement character are also ranked
as low quality; recover their original text from an intact source to repair
them. Input decoding itself is strict. The selector prefers occurrences
supporting the selected definition. Component-conflicting source lines are
used only as a last resort when enough distinct lines exist to fill the
configured limit. If no occurrence supports the selected definition, one source
line is kept for review even when the limit cannot be filled. Any conflicting
line sets the `definition_conflicting_example` candidate diagnostic. Candidates
with a JMdict definition remain eligible for output even when this or another
review signal is present. Repeated identical lines do not create distinct examples;
frequency therefore need not equal the number of available examples.
Example labels show the source tag without a sentence score. Archive comparisons
require score-free example labels. If the automatically selected baseline has
scored examples, the run records `no_baseline` and `baseline_skipped` in its
comparison report; the next completed score-free run can serve as a baseline.
An explicitly selected scored baseline still fails.
The あわせて expression remains available for totals; after a case-marked を or
に complement, its verb and connective particle remain separate for mining.
Source-boundary repairs also distinguish the colloquial ズラかろう and selected
からさ contexts from analyzer misreadings of からい. Other ambiguous からさ
occurrences retain the analyzer's adjective analysis for review.
Classical adjective stems split as しから plus ず or ぬ are recovered when
the reconstructed adjective has both Sudachi and JMdict support; original
components remain available as evidence. Other analyses remain unchanged.
Token repair distinguishes contracted やってける (auxiliary いける) and
predicate-attached けっども (けれども) from the verb ける (蹴る), retaining
original components. Verb-supported kicking inflections remain eligible.
An immediately repeated, source-aligned `ど` prefix before continuative `どける`
is omitted from collection when followed by connective `て`; ordinary `どける`
forms remain eligible.
The contraction repair currently covers terminal てける / でける only; it
does not add potential forms to the 〜ていく grammar card.
Kana しょうめい before する or できる is recovered as an ambiguous compound,
and めい界 as 冥界, retaining analyzer components.
The menu label ならびかえ before で, the potential form ならびかえられる,
and the volitional form ならびかえよう are recovered as 並び替える, retaining
the original analyzer components.
In a menu instruction, は + なす before を選ぶ is recovered as はなす only
when standalone tokenization and JMdict support a verb. A greeting's なしゃ～い
is normalized as the なさい imperative, and なそ～ after a predicate irrealis is
split as な + そう; both colloquial analyses are reserved from lexical extraction.
Ordinary noun uses of なす remain eligible.
Selected source contexts also recover kana きせき as 奇跡 and いせき as 遺跡
when the analyzer splits off せき; ambiguous contexts retain the original analysis.
In いまいちど力をつける, boundary repair recovers いまいちど and 力 from
the analyzer's いまいち and ど力 tokens, retaining the original components.
Before punctuation, あいつめ is repaired to あいつ and the suffix め when the
analyzer splits it as あい and the verb stem つめ; original components are retained.
Dictionary expression merging recognizes なんでもありません and 何でもありません
as なんでもない, retaining the source components.
Prenominal-only JMdict entries are not merged from source spans whose components
are all particles. The attributive かの remains available as a single 連体詞
token, while particle sequences cannot take that mismatched entry regardless of
punctuation. Compatible particle and expression entries remain eligible.
Inflected 見損なう is recovered from split analyzer tokens, retaining their source components.
Dictionary-backed verb compounds ending in a Sudachi non-independent verb are
merged after a continuative stem. Kana にげ + おくれ becomes にげおくれる,
with both source components retained.
Dictionary expression merging recognizes inflected 目をつぶる, including the
all-kana spelling めをつぶる when め is analyzed as the eye noun. Source
components are retained. It also recognizes inflected ピンと来る, including
the dialectal negative ピンとこん, while retaining the source components.
Inflected 眠りにつく is likewise recognized with its original components.
When Sudachi splits a dictionary-backed i-adjective across unchanged
components, its adverbial and split past forms merge to the dictionary form
while retaining their source components. For example, 途方もなく and
途方もなかった become 途方もない. An exact adverb entry such as 言うまでもなく
keeps its own dictionary form.
Inflected とどめを刺す, including kana さす and passive forms, is recognized
with its original components.
Dictionary expression merging also recognizes 気が利く, 気を利かす (including
気を利かせる), and 口をきく, including omitted を and potential forms,
while retaining the source components.
Inflected 痛い目にあう and 痛い目に遭う are recognized with their original
components when the analyzer identifies the final verb as あう or 遭う.
Inflected 身をかわす is recognized with source components, including みかわし
in the equipment name みかわしきゃく.
Inflected 目を覚ます is recognized in kanji and kana spellings, including
the analyzer boundary がめ before をさます; original tokens remain as evidence.
In めざめのこな, the noun 目覚め is recovered from the analyzer verb stem, retaining its original token as evidence.
A dictionary match cannot turn the continuative form of auxiliary ます plus
connective て into the adverb まして; a standalone adverb token remains
available to the まして grammar rule.
A continuative verb stem after genitive の is recovered as a noun when its
exact kanji spelling has one single-reading, noun-only JMdict entry, as in
世界の成り立ち. The recovered reading comes from that entry, and the original
verb component remains as evidence; predicate continuations remain verbal.
The adverb なるだけ remains available when Sudachi recognizes it as one adverb.
When Sudachi instead emits verb なる + particle だけ, a preceding lexical
complement marked by に or an inflected adjective such as 強く keeps the
compositional verb and particle separate. The related expression あるだけ
remains eligible because its dictionary meaning can match the composition. At
least one direct single-token なるだけ adverb occurrence preserves the lexical
candidate under coverage review when the corpus-wide frequency cutoff would
otherwise remove it; compositional verb + particle evidence does not trigger that exception.
Kana そなえる following a direct flower object is assigned to 供える,
while its original analyzer token remains available as source evidence.
Dictionary-backed adjectival nouns such as いわくありげ can also be recovered
when the analyzer splits the noun from あり and げ.
The kana adjectival noun むこうみず is recovered from two noun tokens before な,
with both analyzer tokens retained as evidence.
In direct-object contexts at the start of a sentence or after a noun and genitive
particle, an exact kana noun can be recovered from a split adverbial particle
and common noun when every matching JMdict sense is nominal. Original token
components remain available as evidence; other contexts remain ambiguous.
Exact kana-only noun spans can replace embedded short noun fragments when the
source components have lexical POS and a noun-only JMdict candidate contains a
fragment whose standalone kana lookup is unsupported. Particles, auxiliaries,
and other grammatical boundaries prevent reconstruction. Longer supported
spans take precedence over overlapping dictionary matches, with source
components retained as evidence. A short noun between an auxiliary and suffix
is not collected independently. Definition fallback prefers a sole noun-only
candidate only when the complete kana span consists of independent lexical
tokens (nouns, shape nouns, or adverbs); prefixes and nominal suffixes do not
resolve homophones and retain ordinary dictionary ranking. This selects 雪原 for
せつげん and 左舷 for さげん while preserving priority choices for suffix-based
homophones such as きんだん and しんじゅう. Other homophones with independent
lexical components may still require semantic context beyond token POS.
For a sentence-final でちか, Sudachi can analyze ちか as an adverb after で,
although the source uses childlike でち plus interrogative か. The collector
omits that adverb and adjacent dictionary merges ending in grammatical で when
only sentence-ending particles and punctuation follow, or when clause-ending
punctuation precedes later material; it also handles the isolated で token
Sudachi labels as a conjunction when its source alignment places it directly
before final ちか. Ordinary ちか, なんで, and んで remain
eligible in other contexts. A JMdict common noun that Sudachi labels as a
proper noun can be collected when it is marked by を immediately before a
verb; standalone proper nouns remain filtered. This retains 地下活動 in
地下活動を続ける without enabling all proper-noun tokens. The separate いせる
analysis in いせきっていうんでちか remains unresolved: Sudachi splits いせき as
いせ + き, which does not match the existing せき boundary repair.
For example, past-tense occurrences of できる can be assigned to that verb,
while the separate できた candidate can retain a supported prenominal or
interjection meaning. Ambiguous occurrences can still inflate its frequency.

With `[merge] merge_potential_forms = true`, analyzer-supported potential forms
are grouped with the base verb before filtering, retaining their source examples
and counts. Forms with dictionary senses beyond ability remain separate. The
check is conservative: ambiguous dictionary glosses remain separate as well.
Set the option to `false` to retain separate potential candidates.

JMdict-backed verb compounds recognized by the token merger are retained after
at least two occurrences, even below the configured minimum frequency, provided
they still meet the per-source coverage threshold. A single occurrence follows
the normal frequency filter.

When multiple JMdict entries match a candidate, the definition selector prefers
source-supported contextual matches. Otherwise it ranks matching entries using
source reading and part of speech, then JMdict priority. Ambiguity alone no
longer sends a candidate to review: the fallback can choose a definition for a
different sense or homophone. It prefers senses compatible with the lookup form,
but retains a gloss when every available sense has incompatible restrictions.
For kana homographs, Sudachi's normalized orthographic form is retained separately
from its lemma. It can select an entry when aligned source context supports that
grammatical use, such as a na-adjectival modifier or a predicate describing a
verbal clause. Place-selecting object contexts can support a unique JMdict place
sense. Numeric noun tokens are matched to numeric senses; a short kana reading
such as いち does not select a mixed noun/verb entry like 位置 by JMdict priority
alone. A place sense can still be selected when aligned source context supports
it, as in 正しいいちに戻す or いちを少しずらす. A short token contained in an
exact, aligned, dictionary-backed noun span is not assigned independently. The
exact colloquial form いちんち is also recognized as a lexical span for the
dictionary reading いちにち; the source spelling is preserved. A copula,
reading, POS, or normalized form alone does not resolve entries that remain
plausible in context. Review signals remain available in diagnostics.
Standalone proper nouns remain filtered earlier in the pipeline, a known gap in
recall.

## JMdict test baseline

Integration tests use the configured English-only legacy `JMdict_e` XML. The
tested snapshot was generated **2026-11-23**; the SHA-256 of the uncompressed
XML is `d66a8ac5e9e363368d86a2f8957accb3da10cc5df5b459c5b15647041f2e7d7b`.
This is a data dependency: different editions can change token merging and
definitions. It is not the `JMdict_e_NG` format.

Set `[dictionary].jmdict_path` in `config.toml` to the uncompressed XML, then
run `python scripts/check_jmdict.py` from the repository root. The check returns
nonzero for a missing file or hash mismatch. Obtain the matching snapshot from
a trusted retained copy if available. [EDRDG's distribution](https://www.edrdg.org/pub/Nihongo/00INDEX.html)
provides the current `JMdict_e.gz`, but its daily download may no longer match
the tested snapshot; decompress it before use and check the hash. If the exact
snapshot is unavailable, report that limitation and the actual hash when using
a different edition. Users may choose another edition; evaluate resulting
test failures and behavioral differences before updating this baseline.
Run archives record the actual dictionary hash.

GitHub Actions runs the full suite with `tests/fixtures/jmdict-ci.xml`, a compact
subset of the tested snapshot containing entries exercised by the suite. This
makes CI reproducible without downloading the full dictionary; it does not
replace full-dictionary integration checks. If a new test requires entries,
run `python scripts/update_ci_jmdict.py PATH_TO_JMDICT FORM [FORM ...]` with
the tested snapshot, then run the full suite against both dictionaries. The
fixture is an extract of JMdict, copyright James William Breen and the
Electronic Dictionary Research and Development Group, distributed under the
[CC BY-SA 4.0 licence](https://www.edrdg.org/edrdg/licence.html).

## Performance optimization

After each optimization, analyze the remaining bottlenecks and propose the
most useful next step. Report measurement limitations, including differences in
inputs, configuration, dependencies, cache state and machine load where relevant.

Use `python scripts/profile_expressions.py RUN_DIR/input.sentence.csv --repeat 3`
to time expression matching on a bounded sample of archived examples. The
checksum covers complete match records; tokenization, position aggregation and
checksum calculation are outside the timed section. Archived examples are a
selected sample, not the full corpus. On a 5,000-sentence sample with no
matches, skipping entries whose nouns are absent reduced matching from about
0.61 to 0.13 seconds. The expression step still aligns and counts eligible tokens
for source positions on every sentence; profile that work on representative raw
input before changing it.

To time word-stat aggregation without rerunning the pipeline, use
`python scripts/profile_word_stats.py RUN_DIR/input.sentence.csv --repeat 3`.
This tokenizes a bounded sample of exported examples and times aggregation with
potential-form merging; it does not reproduce merged tokens, grammar reservation,
source distribution, or the full corpus. A 20,000-sentence sample showed that
repeated token eligibility checks dominated the profiled step. Caching eligibility
by lemma, POS and analysis rule reduced the profiled time from 5.47 to 2.77 seconds
on that sample. The remaining time is primarily aggregation and provenance
construction; measuring representative merged streams and allocation costs is
the next useful step before considering more extensive changes.

To profile the merger on a bounded sample of an archived sentence CSV, run:

```sh
python scripts/profile_token_merging.py RUN_DIR/input.sentence.csv --reserve-grammar --diagnostics --repeat 3
```

The sample is limited by `--limit` and `--per-tag`. The report separates
merging time from checksum serialization and includes a checksum of complete
token output and rejection records. Omit `--reserve-grammar` or `--diagnostics`
to measure those configurations; `--max-lookahead` selects the merge limit.
Setup and grammar reservation are outside the reported merge time. Pass
`--profile FILE` to write cProfile data. Compare the same sample, options and
dictionary snapshot; archived examples are a selected sample, not a corpus run.

## Agent command modules

See the [agent command reference](../../agent_commands/README.md) for the
available modules and their shared options.

## Tests

Dictionary-dependent tests use `[dictionary].jmdict_path` from `config.toml` in
the current directory. If there is no configuration file, they use the default
`~/JMdict_e.xml`. Install the Sudachi full dictionary as described in the README.

From the repository root, use focused checks during edits by passing a full
unittest module name such as `src.tests.test_run_report`, or discovery arguments,
to `python scripts/run_tests.py`. Step tests live alongside their implementations;
core and script tests live in their respective `tests` folders, grammar tests in
each rule folder, and cross-component tests and shared helpers in the top-level
`tests` folder.

For pipeline changes, finish the edits and focused checks first, then run the
required full suite against that state:

```sh
python scripts/run_tests.py
```

The runner is quiet on success and returns a nonzero exit status with failure
details on failure. Wait for the process to finish and record its exit status;
silence, a running process, or an interrupted run is not a pass. If later changes
can affect the results, rerun the affected checks, including the full suite when
required. Investigate and fix failures rather than accepting them as a baseline.

For a long run, retain the failure output in a temporary log and capture the
status immediately after the command. For example, in a POSIX shell:

```sh
python scripts/run_tests.py > "${TMPDIR:-/tmp}/tango-miner-tests.log" 2>&1
status=$?
printf 'Test exit status: %s\n' "$status"
```

In PowerShell, using `cmd` for native output redirection:

```powershell
cmd /c 'python scripts/run_tests.py > "%TEMP%\tango-miner-tests.log" 2>&1'
$testExit = $LASTEXITCODE
Write-Host "Test exit status: $testExit"
```

Inspect the log if the exit status is nonzero and retain it until failures are
resolved. If running in the background, track the process or job to completion
and collect its exit status and log; do not infer success from an empty log.
On failure, the runner also reports a missing or mismatched JMdict baseline; it
does not require the baseline for ordinary use or otherwise passing tests.

Query one part of an archive with `python tango_miner.py report summary`,
`warnings`, `diff --previous`, `anki --changes-only`, or
`performance --regressions`. Add `--run RUN` to select an archive,
`--runs-dir DIR` to select an archive root, and `--json` for structured output.

For automatic selection in `report`, `scripts/inspect_run.py`, and
`scripts/compare_runs.py`, set `TANGO_MINER_RUNS_DIR` to an existing archive
root accessible from the worktree. For example, use
`export TANGO_MINER_RUNS_DIR=/path/to/runs` in a POSIX shell or
`$env:TANGO_MINER_RUNS_DIR = 'path/to/runs'` in PowerShell. A relative path is
resolved from the current working directory. `--runs-dir` overrides the
environment variable; without either, the tools use `runs` in the current
directory. Explicit run paths take precedence over automatic selection. This
setting only locates existing archives; it does not add occurrence diagnostics
or start a pipeline run.
The diff uses the recorded CSV comparison baseline; performance and warnings
use the preceding completed run or `--baseline RUN`, with `--threshold PERCENT`
(default 25). Timings are single-run signals, not sustained regressions; compare
input, configuration, dependencies, cache state and machine load. Anki counts
are plans and the status indicates whether they were applied. Missing records
are unavailable, not zero. These commands never mine or contact Anki.

For a single bounded check of the two latest completed archives, including
sentence coverage, compatibility, warnings, timings, and the Anki plan, run:

```sh
python -X utf8 scripts/compare_runs.py --overview --word できた
```

Repeat `--word` for candidate frequency and status comparisons. Omit it for a
general overview; pass two run directories to compare specific completed runs.
Sentence counts describe exported examples, not occurrence-level accuracy.

Compare the two most recent completed run archives without rerunning the
pipeline or contacting Anki:

```sh
python -X utf8 scripts/compare_runs.py --word しれる --word かもしれない
```

Use `--json-output PATH` to save the structured comparison of valid candidates for any two runs.
Pass two run directories to compare particular runs, or use `--runs-dir` to
select another archive root. The report shows candidate additions, removals,
status and frequency changes, input/config equality, and recorded Anki outcomes.
The dropped CSV combines invalid and unresolved candidates; a candidate
removed from output does not by itself identify a deleted Anki note.

For a short, targeted inspection of the latest completed archive, use:

```sh
python -X utf8 scripts/inspect_run.py --word する --word いる --examples 1
python -X utf8 scripts/inspect_run.py --status review --limit 10
python -X utf8 scripts/inspect_run.py --word ないし --rejected-merges --examples 2
python -X utf8 scripts/compare_runs.py --compact --word する --limit 5
```

`inspect_run.py` also accepts a run directory, `--contains`, and output limits
(`--limit`, `--examples`, `--width`). With `--word` and `--occurrences`, it
streams the run's `occurrences.jsonl` and prints a bounded analysis summary;
this requires a run made with occurrence diagnostics enabled. Occurrence totals
include tokens excluded before candidate collection. The dropped/review filter
also includes invalid candidates.

For other JSONL diagnostics, search a field or the whole record without loading
the file into memory or running the pipeline:

```sh
python -X utf8 scripts/query_jsonl.py runs/example-run/occurrences.jsonl --field sentence --contains ないし --show candidate --show sentence
```

Dotted fields traverse arrays; repeated `--show` selects fields. Output is
bounded by `--limit` and `--width`, but the whole file is scanned to count
matches. These records can include source text and paths.

Full corpus checks use the agreed input corpus in the private `.env` described
in [Running](running.md). The wrapper below accepts that path explicitly, resolves
the configuration, explicitly disables Anki, saves output to a log, waits for
completion, and reports the resulting archive. It can optionally compare a
completed baseline and selected candidates:

```sh
python -X utf8 scripts/check_corpus.py --input path/to/agreed-corpus --output-dir path/to/check-output --baseline runs/example-run --word candidate
```

Omit `--baseline` and `--word` when no comparison is needed; see `--help` for
other options. Check the resolved configuration and input before any full run.
The log and archive may contain source text and paths.

Replay a registered grammar rule against an existing historical diagnostic
archive without running the pipeline (new runs do not create these archives):

```sh
python -X utf8 scripts/replay_grammar.py runs/example-run/grammar-shadow.jsonl --rule koto_ga_aru_occasional --limit 10
```

The replay counts raw matches; it does not apply dictionary expression
precedence or example eligibility.

For detailed parsing investigation, add `--occurrence-diagnostics` to a run.
It writes `occurrences.jsonl`, `rejected-merges.jsonl`, and `candidate-diagnostics.jsonl` in the run
archive. These files can be very large and include source text and source
paths. Each occurrence records its normalized sentence, source, token position,
aligned character span (or null if alignment failed), candidate, raw component
evidence, collection eligibility, and the final token analysis rule. The
candidate file records final output status, frequency, reading and definition
for candidates surviving frequency filtering. Join on `candidate`; an eligible
occurrence missing from the candidate file did not survive that filter. Rejected merge records cover dictionary matches actually considered by the greedy merger, with the guard reason and source sentence; they do not include unmatched sequences or alternatives skipped after a successful merge. Candidate diagnostics include review reasons and the selected JMdict entry sequence and forms when available. Older archives may not contain review reasons. Derived potential definitions have no selected entry recorded. The analysis rule does not imply a confidence score. Existing
archives do not have these files unless produced with this option.

Some integration tests require the installed Sudachi dictionary and local
JMdict data. Candidate component provenance is retained in memory for eligible
candidates and supports some definition and parsing corrections; it does not
yet appear in exported CSVs.

The normal pipeline includes grammar cards by default; pass
`--no-grammar` to disable them. Rules create separate grammar candidates when
narrowly supported source examples are found. See the [grammar documentation](../grammar/README.md)
for the individual rules and their supported forms. If Anki is enabled, each
card is included in its normal preview and confirmation workflow. Existing
notes with those exact identities are protected from pruning; the plan refreshes
their meanings, frequencies and scores while preserving other fields. Existing
suffix-style grammar notes are renamed in place through the
Anki plan when the new identity is unambiguous; conflicts are retained for review. Grammar cards use the same scoring formula as vocabulary, including
source position, frequency and source diversity; they are added after lexical
filtering and do not use its minimum-frequency threshold. Grammar and lexical
cards are scored together, and eligible source-aligned grammar occurrences use
the same sentence ranking and deduplication as lexical examples. Fallback fills
the configured limit from distinct source lines when enough exist, preferring
component-compatible lines. Component-conflicting lines fill remaining slots
only when they can complete the limit; if none are compatible, one line is kept
for review even when the limit remains unfilled. Recognized grammar spans are reserved before lexical merging and
collection, unless the existing dictionary merger identifies a complete
expression spanning the construction and its attached word; that occurrence is
then counted as the expression. Other occurrences and
eligible attached words remain lexical. See the point specifications for
construction-specific precedence and reservation. This can change lexical frequencies and may
place absent lexical notes in an Anki deletion plan when pruning is enabled.
Existing filters, including the standalone proper-noun filter, do not fully
match the recall-first goal and should be evaluated before changing them.

See [next steps](../next-steps.md) for current priorities and the
[problematic-entry inventory](../problematic-entries.md) for frequency-based
review examples. The [review evaluation workflow](../review-evaluation.md)
describes how to sample examples and compare independently labeled predictions.
The [analyzer shadow benchmark](../analyzer-shadow-benchmark.md) compares
raw-source token spans without changing mining output.
See [Japanese parsing research](../japanese-parsing-research.md) for analyzer
and evaluation options, and the [pipeline improvement roadmap](../pipeline-improvement-roadmap.md)
for broader work.

Dictionary-backed multi-token expressions that meet the frequency cutoff but
fail the per-source coverage rule are retained. An inflected
expression below the cutoff is also retained when its component
evidence points to a sufficiently frequent dictionary-backed base expression.
Their source
examples can represent different senses. Candidates with a JMdict definition
are eligible for normal CSV and Anki output; coverage and expression concerns
remain visible in candidate diagnostics. Candidates without a JMdict definition
may still be held for review. This path can retain additional expressions beyond
the examples motivating it.

The lexical merger also looks up adjacent noun and verb tokens as a JMdict
expression with an omitted を, using the verb's dictionary form. The candidate
keeps the actual source surface and component evidence. Exact dictionary merges
take precedence and reserved grammar tokens are not crossed. These matches can
be ambiguous with literal object-verb usage; dictionary evidence alone does not
establish the intended sense.

For `追って`, Sudachi currently produces the same `追っ` (`追う`) plus `て`
tokens for its adverb and verb readings. A case-marked object `を` before those
tokens, or a case-marked subject `が` before a `追ってくる` sequence, makes the
merger keep the verb components so the candidate is associated with `追う`;
intervening adverbs such as `どんどん` are allowed. A `が`-marked subject
alone is not enough: the exact JMdict adverb match remains eligible in
`詳細は追って連絡します` and `担当者が追って連絡します`. Unmarked verb uses
remain ambiguous under these cues.
For verb continuative + て/で spans, surface-form matches also check the source
lemma, source-surface reading, and dictionary POS. When those disagree with a
non-verb entry, a case-marked object or a transitive source verb reinforces
the verb analysis. Direct adverb analyses and context-supported matches with
compatible readings remain eligible.


## Pipeline performance measurements

See the [performance plan](../pipeline-performance-plan.md) for findings and
future work.

Set `[profiling] enabled = true` in `config.toml` to collect named phase
measurements in `performance.json`. Each executed step has a `total` in the
report and in `performance.json`, matching the duration in its existing
`steps/*.json` record. Total is elapsed wall time excluding recorded user
waits and includes cache handling. Named phases use elapsed wall time; they
can overlap or omit work, so they need not sum to the total. Failed steps may
have partial measurements. Phases not executed, such as matching on a grammar
cache hit, are absent rather than zero. Profiling is disabled by default.

Steps can use `with self.performance_phase("name"):` around work, or
`self.add_performance_time(name, seconds)` for accumulated intervals. Repeated
names accumulate; `total` is reserved. The grammar step currently records
alignment, matching, expression-precedence preparation, aggregation, and
cache key/read/write phases. Older profiling archives remain readable.

Use `python scripts/report_performance.py RUN_DIR [RUN_DIR ...]` to combine
named timings with stage and cache records. Compare runs only after checking
inputs, configuration, revision, dependencies, cache state and measurement
settings. Timer overhead has not yet been quantified.
