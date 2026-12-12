# 〜みたいに / 〜みたいな

## Contents

- [Meaning](#meaning)
- [Implementation](#implementation)
- [Colloquial みたく](#colloquial-みたく)

Status: [~]

## Meaning

Resemblance.

## Implementation

- Rule: [mitai_ni](../../../src/grammar_rules/rules/mitai_ni/index.py)
- Tests: [mitai_ni tests](../../../src/grammar_rules/rules/mitai_ni/test_index.py)
- Registry identity: `mitai_ni`; stable expression: `〜みたいに / 〜みたいな`.

Matches adjacent noun, pronoun, or finite predicate followed by Sudachi's
separate `みたい` and copular `に` or `な`. The span covers only the latter
two tokens, retaining the attached word; normal dictionary-expression
precedence and reservation apply. Tests cover Sudachi forms, lexical controls,
reservation and card examples.

Other attachments and tokenizations, including standalone or discourse-marker
uses, remain unsupported. Morphology cannot reliably distinguish resemblance
from inference or approximative uses; corpus precision and recall have not
been measured. Finite `みたいだ` is a separate point. See
[stage and precedence](../stage-and-precedence.md).

## Colloquial みたく

Colloquial comparative `みたく` remains a JMdict-backed lexical candidate when
Sudachi analyzes it as one `形状詞 / 助動詞語幹` token. It is not part of this
rule's `みたいに / みたいな` grammar span. A `みる / 見る` continuative token
followed by auxiliary `たい` with surface `たく` stays split instead of being
joined into the homographic adverb; this keeps the `〜たい` matcher available,
including after a connective `て` or `で`. The decision uses token lemma, POS
and inflection evidence.

A tokenizer-only scan of a 92-file run manifest found 32 false JMdict joins
removed and 14 single-token comparative candidates retained. It also found 38
other verb stems ending in `み` before `たく`, which remain distinct, and 87
kanji `見たく` desiderative controls. One `見たく` substring crossed `見` +
past `た` + noun `くせ`; it was not analyzed as the desiderative or comparative
target. The scan had no token-alignment errors and no unresolved target-boundary
cases. Reproduce the scan with
[`scripts/analyze_mitaku_boundary.py`](../../../scripts/analyze_mitaku_boundary.py)
and a completed run's `input-manifest.json`.
