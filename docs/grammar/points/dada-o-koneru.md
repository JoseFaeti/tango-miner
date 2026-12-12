# だだをこねる

- [Meaning](#meaning)
- [Verified coverage](#verified-coverage)
- [Limitations](#limitations)

Status: [x]

## Meaning

Act stubbornly or childishly, especially by throwing a tantrum.

## Verified coverage

Recognizes the adjacent collocation だだ / 駄々 + を + こねる / 捏ねる, with
dictionary, past, te, conditional, and supported negative and polite forms. It
also recognizes こねおる in the supported finite forms, including the source
form こねおって. The matched span begins at だだ and ends at the predicate,
leaving following particles such as も outside the expression.

The source examples verify だだをこねても, だだをこねて, and だだをこねおって.
Focused Sudachi tests cover those examples, common inflections, the 駄々 spelling,
literal-verb and particle controls, source adjacency, reservation, example
surface, and registry/legacy identity integration.

## Limitations

Only the spellings だだ and 駄々 and the specified こねる/こねおる morphology are
matched. Other auxiliaries and non-adjacent or differently analyzed tokenizations
are not covered. Corpus recall has not been measured.
