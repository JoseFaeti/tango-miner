# 〜からして

[Meaning](#meaning) · [Verified behavior and limitations](#verified-behavior-and-limitations)

Status: [~]

## Meaning

Judging from; even.

## Verified behavior and limitations

- Matches a noun or pronoun followed by adjacent Sudachi split-mode C 格助詞
  から, する stem し and 接続助詞 て. The card spans からして and retains
  the preceding noun or pronoun as lexical evidence.
- The reported あずからしてもらう is not a substring match: Sudachi labels
  あず as a person-name noun and splits から・し・て・もらう into separate
  tokens. When a proper noun is followed directly by non-independent verb
  もらう after て, the matcher treats てもらう as the benefactive verb
  continuation and rejects the candidate. This uses POS and continuation
  evidence rather than a surface-word exclusion. Complete verb tokens such as
  預からし and 休まし also fail the noun/particle boundary checks.
- Regressions retain judgment, emphatic 先生からして, the supplied examples,
  and nominalized 彼が来たことからして. Proper nouns remain eligible when
  followed by a judgment or emphasis predicate.
- Focused tests cover judgment and emphasis, colloquial verb forms, spacing,
  unrelated forms, card identity and token reservation. Dictionary expression
  precedence may suppress the card. Other structurally similar cases with a
  literal source reading may remain ambiguous. Other tokenizations and
  corpus-wide precision and recall remain unmeasured; the full corpus pipeline
  is run separately.
