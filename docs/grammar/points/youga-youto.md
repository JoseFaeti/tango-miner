# 〜ようが / 〜ようと

- [Meaning](#meaning)
- [Tracked scope](#tracked-scope)
- [Implementation](#implementation)

Status: [~]

## Meaning

Even if; regardless of whether an action occurs.

## Tracked scope

Requires a verb marked 意志推量形, or an adjacent 未然形 / 連用形 verb plus
よう, followed by が / と marked as a connective or case particle. A
concessive が can be tagged as 格助詞 (e.g. 付き合おうが自由); it is accepted
after verified volitional morphology. When が is tagged as 格助詞, an adjacent
negative adjective is treated as 〜ようがない, including colloquial ねぇ forms.
Particle POS alone cannot distinguish concessive, quotative, and noun-coordination
uses of と; adjacent 〜ようと思う and 〜ようとする are explicitly excluded. Split する + よう forms
are supported when し + よう is tokenized with よう as a suffix (e.g. 勉強しようが).
If Sudachi tags しよう as a noun after an adjacent object particle を, the rule
recovers that construction (e.g. 何をしようが自由だ). Complete paired
〜ようが〜まいが and 〜ようと〜まいと matches remain with their own rules.
Focused analyzer and boundary tests cover the supplied positive and negative
examples, volitional inflections, split する forms, noun coordination, particle
subtypes and intention / attempt controls. In the reported false-positive
sentence, Sudachi assigns やくそう the volitional analysis of やくす although
the context intends the noun 薬草. 格助詞と then connects nouns after なかれ. A
contextual guard rejects that pattern, though it could hide a genuine
concessive reading in the same context. The sentence occurs once in the
recorded corpus, but both the baseline and pre-fix matcher replays rejected it;
the archived runs therefore do not reproduce the reported extraction. This
confirms a misleading Sudachi analysis but does not establish how the earlier
extraction was produced.

A read-only replay reconstructed normalized sentences from the 92 recorded
inputs and loaded existing raw tokens from all 92 cache entries; it retokenized
nothing and found no alignment errors across 524,609 sentences. The baseline
replay reproduced 507 matches. The pre-fix matcher reproduced 505: 505 retained,
two removed, and none added. The removed matches were the useful concessive
付き合おうが in ハチ公が誰と付き合おうが自由だし and the idiomatic negative
しよーが in こういう状況になっちゃ反論のしよーがねぇか…. The case-particle
gate now restores the former and the negative-adjective guard keeps the latter
excluded. The post-fix replay has 506 matches: 506 retained, one removed, and
none added against the baseline. The remaining removal is the 〜ようがない
idiom.

The token-level scan also found 1,790 adjacent volitional + と intention / attempt
controls, eight paired alternatives delegated to their paired rule, 283
expression-precedence suppressions, one negative-predicate idiom, and the one
prohibitive noun-list pattern. Reviewed examples included おこうと思って,
いようがいまいが, 来ようとは, and 洗おうとか; these are controls or nonconcessive
uses. These counts are candidate patterns, not false-negative counts. The
previously removed concessive occurrence is restored; the prohibitive-context
guard remains a possible false-negative risk, and the expression-precedence
suppression cases were sampled rather than individually labeled.

## Implementation

- Rule and focused tests: [youga_youto](../../../src/grammar_rules/rules/youga_youto/)
- Registry identity: `youga_youto`; stable identity: `〜ようが / 〜ようと`.
