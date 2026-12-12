# 〜ことになっている

## Index

- [Meaning](#meaning)
- [Verified behavior](#verified-behavior)
- [Implementation](#implementation)

Status: [~]

## Meaning

An established rule or arrangement. The pattern requires token evidence for a
finite verbal predicate before split ことになっている. It can also describe a
supposed state, so context affects its meaning.

## Verified behavior

- Supports finite verbs, plain verbal negatives, past verbs, and negative past
  predicates. Past forms require the auxiliary た after a verb in continuative
  form; negative past requires 未然形 + なかっ + た. Plain passive forms require
  れる or られる after a verb in 未然形.
- The listed noun/adjective controls are rejected because their preceding token
  is not a finite verb or supported verbal negative. Token evidence cannot
  distinguish every lexical reading that has the same verb + た + こと shape;
  for example, `困ったことになっている` remains ambiguous.
- The supported ている endings include selected past, polite, negative and
  contracted forms. Merged analyzer tokens and other forms are not covered.
- Corpus precision and recall have not been evaluated.

## Implementation

- Rule: [koto_ni_natteiru](../../../src/grammar_rules/rules/koto_ni_natteiru/index.py)
- Tests: [test_index.py](../../../src/grammar_rules/rules/koto_ni_natteiru/test_index.py)
- Registry identity: `koto_ni_natteiru`
