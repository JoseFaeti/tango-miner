# 〜さす

## Contents

- [Meaning](#meaning)
- [Register](#register)
- [Supported behavior](#supported-behavior)
- [Evidence and tests](#evidence-and-tests)
- [Limitations](#limitations)

Status: [x]

## Meaning

Make or let someone do something. The rule creates the grammar card `〜さす`
with reading `さす` and highlights only the causative suffix token.

## Register

Colloquial and dialectal; the standard equivalent is `〜させる`.

## Supported behavior

The source-aligned rule accepts the analyzer's `さす`, `さし`, and `ささ`
forms after an adjacent verb stem or a noun marked `サ変可能` / `サ変形状詞可能`.
It also accepts those nouns before the suffix through an adjacent `くらい` or
`ぐらい` particle. The analyzer can represent verb-attached `さして` and
`さした` as auxiliary `させる` with surface `さし`; the rule accepts that
analysis only after a verb stem. It reserves only the suffix token, leaving the
preceding word available for vocabulary.

For `びっ…くりさす`, the exact adjacent tokens `びっ` + `…` + `くり` provide
the observed split form of `びっくり`. This narrow punctuation case is also
accepted.

## Evidence and tests

The completed baseline contains `イヤなものを続けさすわけにもゆくまい。`,
`おいおい、自己紹介くらいさしてくれよ。`, and
`（奈々）お疲れさま（ノブ）びっ…くりさすなって！`. Focused regressions
check these examples, the listed conjugations, suffix-only reservation, and
lexical controls including `人を刺す`, `針をさして`, and `目指す`.

## Limitations

The rule covers only these analyzer forms and the observed `くらい` / `ぐらい`
connection. It does not resolve every homograph of kana `さす` or support other
punctuation splits. Corpus precision and recall effects have not been measured.
