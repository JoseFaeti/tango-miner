# 〜をもとに

Status: [~]

## Meaning

Based on.

## Implemented coverage

Matches noun or pronoun + をもとに, を元に, or を基に, including the
shared prefix of をもとにして, をもとにする and をもとにした. The
card example and reserved span cover を through に; the preceding noun remains
available as a lexical candidate. Sudachi full-dictionary tokenization and
reservation, identity and lexical retention are covered by focused tests.

When the following token is a verb with Sudachi lemma 戻す, 戻せる, もどす or
もどせる, the rule rejects predicate uses such as バランスを元に戻せる,
心を元に戻してくれた, 設定をもとに戻した, 生命の流れを元にもどしてくれた,
and スイッチをもとにもどさないと. This covers ordinary inflections and both
written forms of the potential verb. A verb in adnominal form directly modifying
a lexical noun is retained, as in 記録を元に戻す方法を考える, where the source
noun is the basis for considering a restoration method. Common nominalizers such
as こと do not trigger this exception.

This contextual distinction is still ambiguous: 記録を元に戻す方法 can also
mean a method for restoring the record itself. Other possible scopes, spellings,
tokenizations and longer predicate chains have not been broadly verified; the
point remains partial.
