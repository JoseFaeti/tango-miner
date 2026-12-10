# ただでは済まない

- [Meaning](#meaning)
- [Implemented behavior](#implemented-behavior)
- [Evidence](#evidence)
- [Verification](#verification)
- [Limitations](#limitations)

Status: [x]

## Meaning

Having serious consequences; costing dearly; cannot get away with it; will not
go unpunished.

## Implemented behavior

The rule requires adjacent ただ + で + は, followed by a negative, polite,
conjectural, or aspectual negative-conjectural form of 済む / すむ. It also
accepts the closely related passive negative 済まされない / すまされない.
Supported endings include 済まない, 済まなかった, 済みません, 済むまい,
negative predicates followed by だろう / でしょう, and 済んでおるまい /
済んでいるまい. The span covers the complete matched construction.

The configured JMdict baseline contains ただでは as entry 2097310, with both
idiomatic consequence glosses and literal “for free” glosses; it has no exact
ただでは済まない entry. When the complete idiom matches, grammar precedence
lets it take priority over that shorter ambiguous dictionary prefix. The
dictionary match remains available when the following predicate is literal,
as in ただでは買えない.

This fixed idiom is separate from the verbal 〜ないでは済まない “must do”
construction and the 〜ないで済む “manage without doing” construction.

## Evidence

JMdict's idiomatic glosses for ただでは are “having serious consequences,”
“costing dearly,” “cannot get away with it,” and “will not go unpunished.” The
broader 〜では済まない / 済まされない construction describes a condition
that cannot settle or excuse the matter ([Japanese grammar reference](https://mainichi-nonbiri.com/grammar/n1-dehasumasarenai/)).
Jitenon lists ただでは済まない as a fixed idiom ([idiom entry](https://kotowaza.jitenon.jp/kotowaza/4544.php)).

## Verification

Sudachi full-dictionary tests cover negative, polite, conjectural, aspectual,
past, and passive-negative forms, including all supplied examples. Controls
cover ただでは手に入らない, ただでは教えてくれない, affirmative ただでは済む,
a different verb lemma, and the missing particle は. Integration checks verify
the longer grammar card takes precedence on an idiomatic match and that the
short JMdict candidate remains lexical in a literal use.

## Limitations

Matching requires the exact ただ spelling, adjacent source tokens, and listed
forms; it does not cover タダ, alternate spellings of ただ, or unlisted
conjectural and aspectual forms. Corpus frequency and corpus-wide precision and
recall have not been measured.
