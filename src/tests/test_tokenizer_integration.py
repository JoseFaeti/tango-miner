"""Small end-to-end expectations for the production tokenizer configuration."""

import csv
import tempfile
import unittest
from pathlib import Path

from src.Artifact import Artifact
from src.Pipeline import Pipeline
from src.steps.AddDefinitionsStep.index import AddDefinitionsStep
from src.steps.AttachSentencesStep.index import AttachSentencesStep
from src.steps.BuildWordStatsStep.index import BuildWordStatsStep, build_word_stats
from src.steps.FilterFrequencyStep.index import FilterFrequencyStep
from src.steps.TokenizeStep.index import (
    TOKENIZER_MODE,
    combine_tokens_jmdict,
    get_jmdict,
    get_tokenizer,
    sudachi_node_to_dict,
)
from src.steps.WriteOutputStep.index import WriteOutputStep
from src.TokenizedSentence import TokenizedSentence


def tokenize_sentence(text: str) -> list[dict]:
    """Parse text with the configured production Sudachi tokenizer."""
    return [
        sudachi_node_to_dict(node)
        for node in get_tokenizer().tokenize(text, TOKENIZER_MODE)
    ]


def token_details(tokens: list[dict]) -> list[tuple[str, str, str, tuple[str, str]]]:
    """Keep the stable fields that define the tokenization contract."""
    return [
        (token["surface"], token["lemma"], token["reading"], tuple(token["pos"][:2]))
        for token in tokens
    ]


class TokenizerIntegrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        # These tests deliberately exercise the real Sudachi and JMdict data.
        cls.jmdict = get_jmdict()

    def test_duplicate_do_prefix_does_not_create_dokeru_candidate(self):
        text = 'タウンにもどって、どどけてあげようよ。'
        raw = tokenize_sentence(text)
        prefix_index = next(i for i, token in enumerate(raw) if token['surface'] == 'ど')
        prefix, verb, connective = raw[prefix_index:prefix_index + 3]
        self.assertEqual(prefix['pos'][0], '接頭辞')
        self.assertEqual((verb['surface'], verb['lemma'], verb['pos'][0]), ('どけ', 'どける', '動詞'))
        self.assertTrue(verb['pos'][5].startswith('連用形'))
        self.assertEqual((connective['surface'], connective['pos'][:2]), ('て', ('助詞', '接続助詞')))

        merged = combine_tokens_jmdict(raw, self.jmdict)
        self.assertEqual(
            [(token['surface'], token['lemma']) for token in merged[prefix_index:prefix_index + 3]],
            [('ど', 'ど'), ('どけ', 'どける'), ('て', 'て')],
        )
        words, _ = build_word_stats([
            TokenizedSentence(text, 'fixture', Path('fixture.txt'), merged),
        ])
        self.assertNotIn('どける', words)
        self.assertIn('もどる', words)

        for valid_text in ('石をどけておいて。', '岩をどけられる。'):
            with self.subTest(valid_text=valid_text):
                valid_raw = tokenize_sentence(valid_text)
                valid_merged = combine_tokens_jmdict(valid_raw, self.jmdict)
                valid_words, _ = build_word_stats([
                    TokenizedSentence(valid_text, 'fixture', Path('fixture.txt'), valid_merged),
                ])
                self.assertEqual(valid_words['どける'].frequency, 1)

    def test_nakushite_verb_is_not_dictionary_expression(self):
        for text in ('川に落ちたときになくしてしまった。',
                     'やる気をなくして寝てばかり。',
                     '大切な帽子をなくしてしまった。',
                     '財布をなくしては困る。'):
            with self.subTest(text=text):
                raw = tokenize_sentence(text)
                verb = next(t for t in raw if t['lemma'] == 'なくす')
                self.assertEqual(verb['pos'][0], '動詞')
                self.assertTrue(verb['pos'][5].startswith('連用形'))
                merged = combine_tokens_jmdict(raw, self.jmdict)
                words, _ = build_word_stats([TokenizedSentence(text, 'fixture', Path('fixture.txt'), merged)])
                self.assertIn('なくす', words)
                self.assertNotIn('なくして', words)
                self.assertNotIn('なくしては', words)

        for lemma in ('なくす', '無くす', '失くす'):
            with self.subTest(lemma=lemma):
                raw = tokenize_sentence('財布をなくしては困る。')
                next(t for t in raw if t['lemma'] == 'なくす')['lemma'] = lemma
                merged = combine_tokens_jmdict(raw, self.jmdict)
                self.assertIn(lemma, [t['lemma'] for t in merged])
                self.assertNotIn('なくして', [t['lemma'] for t in merged])
                self.assertNotIn('なくしては', [t['lemma'] for t in merged])

    def test_inflected_verb_surface_does_not_override_jmdict_homograph(self):
        sentences = (
            'ああ、またおまえと肩を並べて戦うことになりそうだな。',
            'メシとプロテインを並べて食う野郎に言われたくねぇぜ。',
            '魔法を通じてではなく、今度はしっかり、あなたと肩を並べて。',
            '彼は並べて食べた。',
            '本を並べてください。',
            '名前を並べて書く。',
        )
        for text in sentences:
            with self.subTest(text=text):
                raw = tokenize_sentence(text)
                verb = next(token for token in raw if token['surface'] == '並べ')
                self.assertEqual(verb['lemma'], '並べる')
                self.assertEqual(verb['reading'], 'ならべる')
                self.assertEqual(verb['surface_reading'], 'ならべ')
                self.assertEqual(verb['pos'][0], '動詞')
                self.assertTrue(verb['pos'][5].startswith('連用形'))

                rejected = []
                merged = combine_tokens_jmdict(raw, self.jmdict, rejected=rejected)
                lemmas = [token['lemma'] for token in merged]
                self.assertNotIn('並べて', lemmas)
                self.assertIn('並べる', lemmas)
                self.assertTrue(any(
                    event['surface'] == '並べて'
                    and event['reason'] == 'inflected_verb_homograph'
                    for event in rejected
                ))

                words, _ = build_word_stats([
                    TokenizedSentence(text, 'fixture', Path('fixture.txt'), merged),
                ])
                self.assertIn('並べる', words)
                self.assertEqual(words['並べる'].frequency, 1)
                self.assertNotIn('並べて', words)
                definition = self.jmdict.get_most_common_definition(
                    '並べる', component_counts=words['並べる'].component_counts,
                )
                self.assertIsNotNone(definition)
                self.assertNotIn('in general', definition)

    def test_genuine_adverbial_matches_remain_available(self):
        for text, candidate, expected_reading in (
            ('なべて世は事もなし。', 'なべて', 'なべて'),
            ('担当者が追って連絡します。', '追って', 'おって'),
            ('反って良かった。', '反って', 'かえって'),
            ('彼は過って大切な文書を消してしまった。', '過って', 'あやまって'),
            ('彼は極まって遅れて来る。', '極まって', 'きまって'),
        ):
            with self.subTest(text=text):
                raw = tokenize_sentence(text)
                merged = combine_tokens_jmdict(raw, self.jmdict)
                token = next(token for token in merged if token['surface'] == candidate)
                self.assertEqual(token['reading'], expected_reading)
                words, _ = build_word_stats([
                    TokenizedSentence(text, 'fixture', Path('fixture.txt'), merged),
                ])
                self.assertIn(token['lemma'], words)
                component_surfaces = {
                    ''.join(component.surface for component in components)
                    for components in words[token['lemma']].component_counts
                }
                self.assertIn(candidate, component_surfaces)
                definition = self.jmdict.get_most_common_definition(
                    token['lemma'], component_counts=words[token['lemma']].component_counts,
                )
                self.assertIsNotNone(definition)
                if candidate == 'なべて':
                    self.assertIn('in general', definition)

        object_use = combine_tokens_jmdict(
            tokenize_sentence('彼を追って連絡した。'), self.jmdict,
        )
        self.assertNotIn('追って', [token['lemma'] for token in object_use])
        self.assertIn('追う', [token['lemma'] for token in object_use])

    def test_polite_masu_connective_is_not_merged_as_mashite(self):
        sentences = (
            '外しておりまして', 'と思いまして', '聞きましてね',
            'はじめまして', '申しまして', 'ありまして',
        )
        for text in sentences:
            with self.subTest(text=text):
                raw = tokenize_sentence(text)
                auxiliary = next(token for token in raw if token['surface'] == 'まし')
                self.assertEqual(auxiliary['lemma'], 'ます')
                self.assertEqual(auxiliary['pos'][0], '助動詞')
                self.assertTrue(auxiliary['pos'][4].startswith('助動詞-マス'))
                self.assertTrue(auxiliary['pos'][5].startswith('連用形'))

                rejected = []
                merged = combine_tokens_jmdict(raw, self.jmdict, rejected=rejected)
                self.assertNotIn('まして', [token['lemma'] for token in merged])
                words, _ = build_word_stats([
                    TokenizedSentence(text, 'fixture', Path('fixture.txt'), merged),
                ])
                self.assertNotIn('まして', words)
                if text != 'はじめまして':
                    self.assertTrue(any(
                        event['surface'] == 'まして'
                        and event['reason'] == 'auxiliary_masu_connective'
                        for event in rejected
                    ))

    def test_mashite_adverb_and_fixed_expressions_remain_extractable(self):
        cases = (
            ('大人でも難しい。まして子供には無理だ。', 'まして'),
            ('まして今の状況では不可能だ。', 'まして'),
            ('彼でさえ知らないのだから、まして私が知るはずもない。', 'まして'),
            ('はじめまして。', 'はじめまして'),
            ('どういたしまして。', 'どういたしまして'),
            ('契約につきましては、後日説明します。', 'つきましては'),
            ('明けましておめでとうございます。', '明けましておめでとうございます'),
            ('あけましておめでとうございます。', 'あけましておめでとうございます'),
        )
        for text, surface in cases:
            with self.subTest(text=text):
                merged = combine_tokens_jmdict(tokenize_sentence(text), self.jmdict)
                candidate = next(token for token in merged if token['surface'] == surface)
                words, _ = build_word_stats([
                    TokenizedSentence(text, 'fixture', Path('fixture.txt'), merged),
                ])
                self.assertIn(candidate['lemma'], words)
                component_surfaces = {
                    ''.join(component.surface for component in components)
                    for components in words[candidate['lemma']].component_counts
                }
                self.assertIn(surface, component_surfaces)

    def test_keru_constructions_and_kicking_controls(self):
        cases = (
            ('これからは仲良くやってけるに違いないわい。', 'ける', 'いける'),
            ('まあムリだと思うけっども、３０回以上れんぞくでとべたら', 'けっども', 'けれども'),
        )
        for text, surface, lemma in cases:
            with self.subTest(text=text):
                merged = combine_tokens_jmdict(tokenize_sentence(text), self.jmdict)
                self.assertNotIn('ける', [t['lemma'] for t in merged])
                repaired = next(t for t in merged if t['surface'] == surface)
                self.assertEqual(repaired['lemma'], lemma)
                self.assertEqual(''.join(c.surface for c in repaired['components']), surface)
        for text in ('ボールをける。', 'ボールをけった。', 'ボールをけって。',
                     'ボールをければ。', 'ボールをけられる。', '走って蹴る。',
                     '走って、ける。'):
            with self.subTest(text=text):
                raw = tokenize_sentence(text)
                merged = combine_tokens_jmdict(raw, self.jmdict)
                expected = [t for t in raw if t['lemma'] in ('ける', '蹴る')]
                self.assertTrue(expected)
                self.assertTrue(any(t['lemma'] in ('ける', '蹴る') for t in merged))
        tokens = tokenize_sentence(cases[0][0])
        next(t for t in tokens if t['surface'] == 'ける')['grammar_reserved'] = True
        merged = combine_tokens_jmdict(tokens, self.jmdict)
        self.assertTrue(any(t['lemma'] == 'ける' and t.get('grammar_reserved') for t in merged))

    def test_uru_compounds_and_inflections(self):
        for text, surface in (
            ('今までの展開から考えるとじゅうぶんありえると思うわ。', 'ありえる'),
            ('本当にありえないことも、いくらでもあるけどね。', 'ありえ'),
            ('ありうる。', 'ありうる'),
            ('起こり得た。', '起こり得'),
            ('起こり得ない。', '起こり得'),
        ):
            with self.subTest(text=text):
                merged = combine_tokens_jmdict(tokenize_sentence(text), self.jmdict)
                word = next(t for t in merged if t['surface'] == surface)
                self.assertEqual(word['analysis_rule'], 'jmdict_uru_verb')
                self.assertEqual(''.join(c.surface for c in word['components']), surface)
                self.assertTrue(self.jmdict.lookup_word(word['lemma']))
        for text in ('利益を得る。', '行かざるを得ない。'):
            merged = combine_tokens_jmdict(tokenize_sentence(text), self.jmdict)
            self.assertFalse(any(t.get('analysis_rule') == 'jmdict_uru_verb' for t in merged))
        tokens = tokenize_sentence('ありえない。')
        tokens[1]['grammar_reserved'] = True
        merged = combine_tokens_jmdict(tokens, self.jmdict)
        self.assertFalse(any(t.get('analysis_rule') == 'jmdict_uru_verb' for t in merged))

    def test_kazaru_noun_boundaries_and_verb_controls(self):
        cases = (
            ('かざんがおおきくどっかんするまえにみつけるでち！', '火山', ['かざん']),
            ('かざんのしまドリューンへゆきなさい。', '火山', ['かざん']),
            ('ではオマエらでかざりものをさがせ！', '飾り物', ['かざり', 'もの']),
        )
        for sentence, lemma, components in cases:
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                noun = next(t for t in merged if t['lemma'] == lemma)
                self.assertEqual([c.surface for c in noun['components']], components)
                self.assertNotIn('かざる', [t['lemma'] for t in merged])
        for sentence in ('花をかざる。', '部屋をかざり、ものを探す。'):
            merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
            self.assertIn('かざる', [t['lemma'] for t in merged])
            self.assertNotIn('飾り物', [t['lemma'] for t in merged])
        tokens = tokenize_sentence(cases[2][0])
        next(t for t in tokens if t['surface'] == 'もの')['grammar_reserved'] = True
        merged = combine_tokens_jmdict(tokens, self.jmdict)
        self.assertNotIn('飾り物', [t['lemma'] for t in merged])

    def test_misokonau_inflections_and_controls(self):
        for sentence, surface in (
            ('予選落ちなんて見損なったわ！', '見損なっ'),
            ('ふん腑抜けおって、∠見損なったぞ、レツオウ', '見損なっ'),
            ('彼を見損なう。', '見損なう'),
            ('彼を見損なわない。', '見損なわ'),
        ):
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                verb = next(t for t in merged if t['lemma'] == '見損なう')
                self.assertEqual(verb['surface'], surface)
                self.assertEqual([c.surface for c in verb['components']], ['見', surface[1:]])
        for sentence, lemma in (('信用を損なった。', '損なう'), ('映画を見損ねた。', '損ねる')):
            merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
            self.assertIn(lemma, [t['lemma'] for t in merged])
            self.assertNotIn('見損なう', [t['lemma'] for t in merged])
        tokens = tokenize_sentence('彼を見損なった。')
        next(t for t in tokens if t['lemma'] == '損なう')['grammar_reserved'] = True
        merged = combine_tokens_jmdict(tokens, self.jmdict)
        self.assertNotIn('見損なう', [t['lemma'] for t in merged])

    def test_naribikae_menu_potential_and_volitional(self):
        cases = (
            ('体力のない者は『ならびかえ』で後列に下げること！', 'ならびかえ', ['ならび', 'か', 'え']),
            ('もしほかに挑みたい者がいればならびかえでその者を先頭にするが良い。', 'ならびかえ', ['ならび', 'か', 'え']),
            ('メニュー画面の『ならびかえ』から、前列と後列を変更できるぞい。', 'ならびかえ', ['ならび', 'か', 'え']),
            ('今はならびかえられる仲間がいない。', 'ならびかえ', ['ならび', 'かえ']),
            ('女王さまはならびかえようとした。', 'ならびかえよう', ['ならび', 'かえよう']),
        )
        candidate_sentences = []
        for sentence, surface, components in cases:
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                item = next(t for t in merged if t['lemma'] == '並び替える')
                self.assertEqual(item['surface'], surface)
                self.assertEqual([c.surface for c in item['components']], components)
                if surface.endswith('よう'):
                    self.assertEqual(item['pos'][5], '意志推量形')
                candidate_sentences.append(TokenizedSentence(sentence, 'fixture', Path('fixture.txt'), merged))
        words, _ = build_word_stats(candidate_sentences)
        self.assertEqual(words['並び替える'].frequency, len(cases))
        for sentence in ('店のならびか、ええと、どちらですか。', 'ならびが変わる。'):
            merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
            self.assertNotIn('並び替える', [t['lemma'] for t in merged])
        tokens = tokenize_sentence(cases[0][0])
        next(t for t in tokens if t['surface'] == 'か')['grammar_reserved'] = True
        merged = combine_tokens_jmdict(tokens, self.jmdict)
        self.assertNotIn('並び替える', [t['lemma'] for t in merged])

    def test_nasu_false_positives_and_lexical_nasu_controls(self):
        false_positive_sentences = (
            '道中わからないことがあった時はXボタンを押してはなすを選びエマの話を聞くとよいじゃろう。',
            'おかえりなしゃ～い',
            '（ナナ）でも似合わなそ～',
        )
        positive_sentences = ('なすを食べる', 'なすの天ぷら')
        sentences = []
        merged_by_text = {}
        raw_by_text = {}
        origin = Path('fixture.txt')

        for text in (*false_positive_sentences, *positive_sentences):
            raw = tokenize_sentence(text)
            raw_by_text[text] = raw
            merged = combine_tokens_jmdict(raw, self.jmdict)
            merged_by_text[text] = merged
            sentences.append(TokenizedSentence(text, 'fixture', origin, merged))

        self.assertIn(('なす', 'なす', ('名詞', '普通名詞')),
                      [(token['surface'], token['lemma'], tuple(token['pos'][:2]))
                       for token in raw_by_text[false_positive_sentences[0]]])
        for text, surface in ((false_positive_sentences[1], 'なしゃ'),
                              (false_positive_sentences[2], 'なそ')):
            with self.subTest(raw_sentence=text):
                original = next(token for token in raw_by_text[text]
                                if token['surface'] == surface)
                self.assertEqual(original['lemma'], 'なす')
                self.assertEqual(original['pos'][0], '動詞')

        words, segmented = build_word_stats(sentences)
        for sentence in segmented[:len(false_positive_sentences)]:
            with self.subTest(sentence=sentence.text):
                self.assertNotIn('なす', sentence.lemma_occurrences)

        option_verb = next(
            token for token in merged_by_text[false_positive_sentences[0]]
            if token.get('analysis_rule') == 'kana_verb_option_boundary'
        )
        self.assertEqual(option_verb['lemma'], 'はなす')
        self.assertEqual([part.surface for part in option_verb['components']], ['は', 'なす'])
        self.assertIn('はなす', words)
        talk_entry = self.jmdict.select_definition_entry('はなす', words['はなす'].component_counts)
        self.assertIn('話す', [form['form'] for form in talk_entry['kanji']])

        nasai = next(
            token for token in merged_by_text[false_positive_sentences[1]]
            if token.get('analysis_rule') == 'nasai_colloquial_contraction'
        )
        self.assertEqual(nasai['lemma'], 'なさる')
        self.assertTrue(nasai['grammar_reserved'])

        sou_tokens = [
            token for token in merged_by_text[false_positive_sentences[2]]
            if token.get('analysis_rule') == 'negative_sou_colloquial'
        ]
        self.assertEqual([(token['surface'], token['lemma']) for token in sou_tokens],
                         [('な', 'ない'), ('そ', 'そう')])
        self.assertTrue(all(token['grammar_reserved'] for token in sou_tokens))

        self.assertEqual(words['なす'].frequency, len(positive_sentences))
        for index, text in enumerate(positive_sentences, start=len(false_positive_sentences)):
            with self.subTest(sentence=text):
                self.assertEqual(
                    [item[0] for item in segmented[index].lemma_occurrences['なす']], ['なす']
                )
        eggplant_entry = self.jmdict.select_definition_entry(
            'なす', words['なす'].component_counts
        )
        self.assertIn('茄子', [form['form'] for form in eggplant_entry['kanji']])

    def test_ojikeduku_preserves_source_and_components(self):
        for sentence, surface in (
            ('なんだよおじけづいたのか？', 'おじけづい'),
            ('さてはおじけづきでもしたのか？', 'おじけづき'),
            ('おじけづくとでも思ってるのかしら！', 'おじけづく'),
        ):
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                verb = next(t for t in merged if t['lemma'] == '怖気づく')
                self.assertEqual(verb['surface'], surface)
                self.assertEqual([c.surface for c in verb['components']], ['おじけ', surface[3:]])
                self.assertNotIn('おじける', [t['lemma'] for t in merged])
        merged = combine_tokens_jmdict(tokenize_sentence('おじけた。'), self.jmdict)
        self.assertIn('おじける', [t['lemma'] for t in merged])
        self.assertNotIn('怖気づく', [t['lemma'] for t in merged])

    def test_aitsume_boundary_and_verb_controls(self):
        for sentence in ('スタミナ回復ドラッグセットかあいつめ、きっちり商売してやがるぜ。',
                         'あいつめ、許さない。'):
            with self.subTest(sentence=sentence):
                tokens = tokenize_sentence(sentence)
                merged = combine_tokens_jmdict(tokens, self.jmdict)
                pronoun = next(t for t in merged if t['lemma'] == 'あいつ')
                self.assertEqual([c.surface for c in pronoun['components']], ['あい', 'つめ'])
                self.assertIn('め', [t['surface'] for t in merged])
                self.assertNotIn('つめる', [t['lemma'] for t in merged])
        for sentence in ('荷物をつめる。', '荷物をつめて出かける。'):
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                self.assertIn('つめる', [t['lemma'] for t in merged])
        tokens = tokenize_sentence('あいつめ、許さない。')
        tokens[1]['grammar_reserved'] = True
        merged = combine_tokens_jmdict(tokens, self.jmdict)
        self.assertEqual([t['surface'] for t in merged[:2]], ['あい', 'つめ'])

    def test_imaichido_boundary_and_shorter_word_control(self):
        sentence = 'いまいちど力をつけて出直してくるがよい。'
        tokens = tokenize_sentence(sentence)
        merged = combine_tokens_jmdict(tokens, self.jmdict)
        self.assertEqual([t['lemma'] for t in merged[:2]], ['いまいちど', '力'])
        self.assertEqual([c.surface for c in merged[0]['components']], ['いまいち', 'ど力'])
        self.assertEqual([c.surface for c in merged[1]['components']], ['ど力'])
        self.assertNotIn('いまいち', [t['lemma'] for t in merged])
        control = combine_tokens_jmdict(tokenize_sentence('いまいち力が出ない。'), self.jmdict)
        self.assertIn('いまいち', [t['lemma'] for t in control])
        tokens[1]['grammar_reserved'] = True
        reserved = combine_tokens_jmdict(tokens, self.jmdict)
        self.assertEqual([t['surface'] for t in reserved[:2]], ['いまいち', 'ど力'])

    def test_mei_compounds_and_standalone_niece(self):
        cases = [
            ('場所さえくれれば、しょうめいしてやるぞ！', 'しょうめい'),
            ('しょうめいできるんですたべてください！', 'しょうめい'),
            ('沈ぼつ船とともに沈んだというめい界の地図。', '冥界'),
        ]
        for sentence, lemma in cases:
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                item = next(t for t in merged if t['lemma'] == lemma)
                self.assertEqual(''.join(c.surface for c in item['components']), item['surface'])
                self.assertNotIn('めい', [t['lemma'] for t in merged])
        merged = combine_tokens_jmdict(tokenize_sentence('めいが遊びに来た。'), self.jmdict)
        self.assertIn('めい', [t['lemma'] for t in merged])
        self.assertNotIn('めいが', [t['lemma'] for t in merged])

    def test_seki_split_nouns_and_ambiguous_controls(self):
        cases = [
            ('にきせきをあたえたり教えをといたりなさっているのよ。', '奇跡'),
            ('私は、いせきにせんにゅうししらべてみようと思う。', '遺跡'),
            ('クリス「この街の東に古代からあるという、いせきがあります。', '遺跡'),
        ]
        for sentence, lemma in cases:
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                item = next(t for t in merged if t['lemma'] == lemma)
                self.assertEqual(''.join(c.surface for c in item['components']), item['surface'])
                self.assertNotIn('せき', [t['lemma'] for t in merged])
        for sentence in ('せきに座る。', 'きせきが起きた。', 'いせきがある。'):
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                self.assertFalse(any(t.get('analysis_rule') == 'seki_noun_boundary' for t in merged))

    def test_nandemo_arimasen_recovers_negative_expression(self):
        for sentence in ['おっとっと、危ない危ないなんでもありませんよ。',
                         'べつになんでもありませんよ。', '何でもありません。']:
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                expression = next(t for t in merged if t['lemma'] == 'なんでもない')
                self.assertTrue(expression['dictionary_expression'])
                self.assertEqual(''.join(c.surface for c in expression['components']),
                                 expression['surface'])
                self.assertNotIn('なんでもあり', [t['lemma'] for t in merged])
        for sentence in ['なんでもあります。', 'なんでもあり。', 'なんでもありませんか。']:
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                if sentence != 'なんでもありませんか。':
                    self.assertNotIn('なんでもない', [t['lemma'] for t in merged])
                else:
                    self.assertIn('なんでもない', [t['lemma'] for t in merged])
        from pathlib import Path

        from src.Artifact import Artifact
        from src.Grammar import ExcludeGrammarTokensStep, GrammarStep
        from src.steps.TokenizeStep.index import tokenize_raw_sentences

        raw = tokenize_raw_sentences(['べつになんでもありませんよ。'],
                                     tag='source', source_path=Path('source.txt'))
        stage = GrammarStep(prefer_expressions=True)
        reserved = ExcludeGrammarTokensStep(stage).process(stage.process(Artifact(raw)))
        merged = combine_tokens_jmdict(reserved.data[0].tokens, self.jmdict)
        self.assertIn('なんでもない', [t['lemma'] for t in merged])

        tokens = tokenize_sentence('なんでもありません。')
        tokens[4]['grammar_reserved'] = True
        self.assertNotIn('なんでもない', [t['lemma'] for t in combine_tokens_jmdict(tokens, self.jmdict)])

    def test_hon_possessive_and_modifier(self):
        for sentence in [
            '本の通りに作ったら、意外に簡単に出来上がりそうだ。',
            '店自体を、本のトランクルムのように見立てている訳か。',
            '風花が持ってきた本の通りに作ってみることにした。',
        ]:
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                self.assertIn('本', [t['lemma'] for t in merged])
                self.assertNotIn('本の', [t['lemma'] for t in merged])
        for sentence in ['本の少しだけ待ってください。', 'ほんの少しだけ待ってください。']:
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                self.assertTrue(any(t['lemma'] in {'本の少し', 'ほんの少し'} for t in merged))

    def test_awasete_verb_and_adverb(self):
        for sentence in ['自分の戦い方にあわせてちゃんと選ぶのが大切なんだ。',
                         'となりの兵士と歩調をあわせておごそかに歩く。',
                         '皆でちからをあわせてきっと守ってみせる！']:
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                verb = next(t for t in merged if t['lemma'] == 'あわせる')
                self.assertEqual(verb['surface'], 'あわせ')
                self.assertNotIn('あわせて', [t['lemma'] for t in merged])
        for sentence in ['あわせて三人です。', '合計であわせて三人です。']:
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                expression = next(t for t in merged if t['lemma'] == 'あわせて')
                self.assertEqual([c.surface for c in expression['components']], ['あわせ', 'て'])

    def test_kudatte_verb_particle_and_adverb(self):
        for sentence in ['幻光河を下ってグアド族のグアドサラム',
                         '2回目は“左下”って書いてるのに下の左の左の下って、結局は左下ですよね。',
                         'ガボ「地面の下ってひんやりするな。']:
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                self.assertNotIn('下って', [t['lemma'] for t in merged])
                self.assertIn('下る' if sentence.startswith('幻光河') else '下',
                              [t['lemma'] for t in merged])
        merged = combine_tokens_jmdict(tokenize_sentence('時代が下って、文化が変わった。'), self.jmdict)
        self.assertIn('下って', [t['lemma'] for t in merged])

    def test_otte_case_marked_verb_and_adverb(self):
        for sentence in ('詳細は追って連絡します。', '担当者が追って連絡します。'):
            with self.subTest(sentence=sentence):
                adverb_tokens = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                adverb = next(t for t in adverb_tokens if t['lemma'] == '追って')
                self.assertEqual(adverb['analysis_rule'], 'jmdict_surface_merge')

        for sentence in ('メルを追って遺跡へ', '彼を追って走った。',
                         '敵を追ってきた。', '後を追ってきたの！',
                         '私たちが追ってきたのはセフィロスではなかったのか…？',
                         '今まで私たちが追ってきたのはセフィロスじゃなかったの？',
                         '魔物たちがどんどん追ってきてたからみんな必死に逃げたの！'):
            with self.subTest(sentence=sentence):
                raw = tokenize_sentence(sentence)
                self.assertTrue(any(t['lemma'] == '追う' and t['pos'][0] == '動詞'
                                    for t in raw))
                rejected = []
                merged = combine_tokens_jmdict(raw, self.jmdict, rejected=rejected)
                self.assertNotIn('追って', [t['lemma'] for t in merged])
                self.assertIn('追う', [t['lemma'] for t in merged])
                self.assertTrue(any(event['reason'] == 'ou_te_case_marked_verb'
                                    for event in rejected))

                words, _ = build_word_stats([
                    TokenizedSentence(sentence, 'source', Path('source.txt'), merged)
                ])
                self.assertIn('追う', words)
                self.assertNotIn('追って', words)

    def test_itai_me_ni_au_inflections(self):
        for sentence, word, surface in [
            ('痛い目にあわないうちにとっととけえりな！', '痛い目にあう', '痛い目にあわ'),
            ('痛い目にあいます。', '痛い目にあう', '痛い目にあい'),
            ('痛い目に遭わない。', '痛い目に遭う', '痛い目に遭わ'),
            ('痛い目にあう。', '痛い目にあう', '痛い目にあう'),
        ]:
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                expression = next(t for t in merged if t['lemma'] == word)
                self.assertEqual(expression['surface'], surface)
                self.assertEqual(''.join(c.surface for c in expression['components']), surface)
                self.assertTrue(expression['dictionary_expression'])
        for sentence in ['痛い目を開ける。', '痛い目に薬をさす。', '痛い目に、あう。']:
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                self.assertNotIn('痛い目にあう', [t['lemma'] for t in merged])
                self.assertIn('痛い目', [t['lemma'] for t in merged])
        tokens = tokenize_sentence('痛い目にあわない。')
        tokens[2]['grammar_reserved'] = True
        self.assertNotIn('痛い目にあう', [t['lemma'] for t in combine_tokens_jmdict(tokens, self.jmdict)])
        from pathlib import Path

        from src.Artifact import Artifact
        from src.Grammar import ExcludeGrammarTokensStep, GrammarStep
        from src.steps.TokenizeStep.index import tokenize_raw_sentences

        raw = tokenize_raw_sentences(['痛い目にあわないうちにとっととけえりな！'],
                                     tag='source', source_path=Path('source.txt'))
        stage = GrammarStep(prefer_expressions=True)
        reserved = ExcludeGrammarTokensStep(stage).process(stage.process(Artifact(raw)))
        merged = combine_tokens_jmdict(reserved.data[0].tokens, self.jmdict)
        self.assertIn('痛い目にあう', [t['lemma'] for t in merged])

    def test_hitsuyou_to_suru_lexical_passive(self):
        from pathlib import Path

        from src.Artifact import Artifact
        from src.Grammar import ExcludeGrammarTokensStep, GrammarStep
        from src.grammar_rules.rules.tosareru.index import RULE as BASE
        from src.grammar_rules.rules.tosareteiru.index import RULE as ASPECT
        from src.steps.TokenizeStep.index import tokenize_raw_sentences

        texts = ['必要とされる人のみが永遠の命をあたえられる世が！',
                 '必要とされた。', '必要とされています。', '必要とする。',
                 '必要としない。',
                 '禁断の古代呪法のために、たくさんの魂を必要とされている。']
        for prefer in (False, True):
            raw = tokenize_raw_sentences(texts, tag='source', source_path=Path('source.txt'))
            stage = GrammarStep(rules=(BASE, ASPECT), prefer_expressions=prefer)
            reserved = ExcludeGrammarTokensStep(stage).process(stage.process(Artifact(raw)))
            words = {}
            stage.add_cards(words)
            self.assertNotIn(BASE.expression, words)
            self.assertNotIn(ASPECT.expression, words)
            for source in reserved.data:
                with self.subTest(text=source.text, prefer=prefer):
                    self.assertFalse(any(t.get('grammar_reserved') for t in source.tokens))
                    merged = combine_tokens_jmdict(source.tokens, self.jmdict)
                    expression = next(t for t in merged if t['lemma'] == '必要とする')
                    self.assertTrue(expression['dictionary_expression'])
                    self.assertEqual(''.join(c.surface for c in expression['components']),
                                     expression['surface'])
                    self.assertEqual([c.lemma for c in expression['components']],
                                     ['必要', 'と', 'する'])
        for text in ('問題とされる。', '必要と、される。', '必要だとされる。'):
            merged = combine_tokens_jmdict(tokenize_sentence(text), self.jmdict)
            self.assertNotIn('必要とする', [t['lemma'] for t in merged])

    def test_nemuri_ni_tsuku_inflections(self):
        for sentence in [
            'マナを生み出す新たなマナの樹となって眠りにつきます。',
            '”“つぎの日、「朽ちし馬」は眠りにつき、大地の骨となる。',
        ]:
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                expression = next(t for t in merged if t['lemma'] == '眠りにつく')
                self.assertEqual(expression['surface'], '眠りにつき')
                self.assertEqual(''.join(c.surface for c in expression['components']), '眠りにつき')
                self.assertTrue(expression['dictionary_expression'])

        for sentence in ['眠りにつく。', '眠りについた。', '眠りにつかない。']:
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                self.assertIn('眠りにつく', [t['lemma'] for t in merged])
        for sentence in ['眠りがつづく。', '眠りに、つきます。', '仕事につきます。']:
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                self.assertNotIn('眠りにつく', [t['lemma'] for t in merged])
        tokens = tokenize_sentence('眠りにつきます。')
        tokens[2]['grammar_reserved'] = True
        self.assertNotIn('眠りにつく', [t['lemma'] for t in combine_tokens_jmdict(tokens, self.jmdict)])

        from pathlib import Path

        from src.Artifact import Artifact
        from src.Grammar import ExcludeGrammarTokensStep, GrammarStep
        from src.steps.TokenizeStep.index import tokenize_raw_sentences

        raw = tokenize_raw_sentences(['眠りにつきます。', '眠りにつき、大地の骨となる。'],
                                     tag='source', source_path=Path('source.txt'))
        stage = GrammarStep(prefer_expressions=True)
        reserved = ExcludeGrammarTokensStep(stage).process(stage.process(Artifact(raw)))
        for source in reserved.data:
            merged = combine_tokens_jmdict(source.tokens, self.jmdict)
            self.assertIn('眠りにつく', [t['lemma'] for t in merged])

    def test_mezame_powder_noun_and_verb_controls(self):
        sentence = 'さあこのめざめのこなをもって村にお戻りなさい。'
        tokens = tokenize_sentence(sentence)
        merged = combine_tokens_jmdict(tokens, self.jmdict)
        noun = next(t for t in merged if t['lemma'] == '目覚め')
        self.assertEqual(noun['surface'], 'めざめ')
        self.assertEqual(noun['reading'], 'めざめ')
        self.assertEqual(noun['components'][0].lemma, 'めざめる')
        self.assertNotIn('めざめる', [t['lemma'] for t in merged])
        for sentence in ('朝めざめた。', 'めざめの早い人。'):
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                self.assertFalse(any(t.get('analysis_rule') == 'mezame_powder_noun' for t in merged))
        tokens[2]['grammar_reserved'] = True
        merged = combine_tokens_jmdict(tokens, self.jmdict)
        self.assertFalse(any(t.get('analysis_rule') == 'mezame_powder_noun' for t in merged))

    def test_kana_flower_offering_keeps_source_verb_evidence(self):
        for sentence in ['まいにちさいだんにおはなをそなえにくるよ',
                         '墓に花をそなえた。']:
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                verb = next(t for t in merged if t['lemma'] == '供える')
                self.assertEqual(verb['reading'], 'そなえる')
                self.assertEqual(verb['components'][0].lemma, 'そなえる')
                self.assertEqual(verb['components'][0].surface, verb['surface'])
        for sentence in ['災害にそなえる。', '武器をそなえる。', '花がそなえられた。']:
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                self.assertNotIn('供える', [t['lemma'] for t in merged])
                self.assertIn('そなえる', [t['lemma'] for t in merged])

    def test_split_adjective_stems_before_sou_and_garu(self):
        for sentence, surface in [
            ('風花は少し照れ臭そうにしている。', '照れ臭'),
            ('照れくさがってライブ行くのもやめるとか言いだしかねない', '照れくさ'),
        ]:
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                adjective = next(t for t in merged if t['lemma'] == '照れくさい')
                self.assertEqual(adjective['surface'], surface)
                self.assertEqual(adjective['reading'], 'てれくさい')
                self.assertEqual(''.join(c.surface for c in adjective['components']), surface)
                self.assertNotIn('照れ', [t['lemma'] for t in merged])

        for sentence, expected in [('恥ずかしそうだ。', '恥ずかしい'),
                                   ('面白がっている。', '面白い'),
                                   ('照れがある。', '照れ')]:
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                self.assertIn(expected, [t['lemma'] for t in merged])
                self.assertNotIn('照れくさい', [t['lemma'] for t in merged])

        # Exercise the same recovery on a different dictionary adjective,
        # using a split analysis that Sudachi does not produce in this context.
        tokens = tokenize_sentence('恥ずかしそうだ。')
        prefix = tokenize_sentence('気')[0]
        merged = combine_tokens_jmdict([prefix] + tokens, self.jmdict)
        adjective = next(t for t in merged if t['lemma'] == '気恥ずかしい')
        self.assertEqual(adjective['surface'], '気恥ずかし')
        self.assertEqual(''.join(c.surface for c in adjective['components']), '気恥ずかし')

        tokens = tokenize_sentence('照れくさがっている。')
        tokens[1]['grammar_reserved'] = True
        self.assertNotIn('照れくさい', [t['lemma'] for t in
                                      combine_tokens_jmdict(tokens, self.jmdict)])

    def test_chotto_mi_requires_noun_context(self):
        for sentence in [
            'えっとね、まず本屋でしょー服もちょっと見たいしー',
            'ちょっと見ないあいだに、お姉さんっぽくなったなー！',
            '僕ぁただ、りせちーが好きで、部屋とか、ちょっと見てみたくて',
        ]:
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                self.assertNotIn('ちょっと見', [t['lemma'] for t in merged])
                self.assertIn('見る', [t['lemma'] for t in merged])

        for sentence in ['ちょっと見では分からない。', 'ちょっと見は普通だ。']:
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                expression = next(t for t in merged if t['lemma'] == 'ちょっと見')
                self.assertEqual(expression['surface'], 'ちょっと見')

    def test_kaze_wo_hiku_inflections_preserve_source_evidence(self):
        for sentence, surface in [('油断して風邪を引かないようにしましょう。', '風邪を引か'),
                                  ('風邪をひいた。', '風邪をひい'),
                                  ('風邪を引く。', '風邪を引く')]:
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                expression = next(t for t in merged if t['lemma'] == '風邪を引く')
                self.assertEqual(expression['surface'], surface)
                self.assertEqual(''.join(c.surface for c in expression['components']), surface)
        for sentence in ('風邪がひどい。', '線を引かない。', '風邪を治す。'):
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                self.assertNotIn('風邪を引く', [t['lemma'] for t in merged])
        tokens = tokenize_sentence('風邪を引かない。')
        tokens[1]['grammar_reserved'] = True
        self.assertNotIn('風邪を引く', [t['lemma'] for t in combine_tokens_jmdict(tokens, self.jmdict)])

    def test_me_wo_tsuburu_inflections_preserve_source_evidence(self):
        for sentence, surface in [
            ('私は、家を守るため帝国の横暴に目をつぶってきた。', '目をつぶっ'),
            ('テム：ぼくは目をつぶってグラスを一気にのみほした！', '目をつぶっ'),
            ('ここから先は目をつぶってるので手を引いて連れてってほしいでがす。',
             '目をつぶっ'),
            ('めをつぶってみますか？', 'めをつぶっ'),
        ]:
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                expression = next(t for t in merged if t['lemma'] == '目をつぶる')
                self.assertEqual(expression['surface'], surface)
                self.assertEqual(''.join(c.surface for c in expression['components']), surface)

        for sentence in ['目がつぶれた。', '目を大きく開いた。', '目を、つぶった。',
                         '芽をつぶった。']:
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                self.assertNotIn('目をつぶる', [t['lemma'] for t in merged])
        from pathlib import Path

        from src.Artifact import Artifact
        from src.Grammar import ExcludeGrammarTokensStep, GrammarStep
        from src.steps.TokenizeStep.index import tokenize_raw_sentences

        raw = tokenize_raw_sentences(['目をつぶってきた。', '目をつぶってる。'],
                                     tag='source', source_path=Path('source.txt'))
        stage = GrammarStep(prefer_expressions=True)
        reserved = ExcludeGrammarTokensStep(stage).process(stage.process(Artifact(raw)))
        for source in reserved.data:
            merged = combine_tokens_jmdict(source.tokens, self.jmdict)
            self.assertIn('目をつぶる', [t['lemma'] for t in merged])

        tokens = tokenize_sentence('目をつぶった。')
        tokens[2]['grammar_reserved'] = True
        self.assertNotIn('目をつぶる', [t['lemma'] for t in combine_tokens_jmdict(tokens, self.jmdict)])

    def test_me_wo_samasu_inflections_and_boundary(self):
        from pathlib import Path

        from src.Artifact import Artifact
        from src.Grammar import ExcludeGrammarTokensStep, GrammarStep
        from src.steps.TokenizeStep.index import tokenize_raw_sentences

        examples = [
            ('目をさませば、森は道をひらくと言われています', '目をさませ'),
            ('わしの妻が目をさましてこの話を聞いたらどれほど悲しむことか…', '目をさまし'),
            ('グランパがめをさましたらいっしょに海をおよぐのにね下の方から声が聞こえる…', 'めをさまし'),
            ('目を覚ました。', '目を覚まし'),
        ]
        raw = tokenize_raw_sentences([sentence for sentence, _ in examples],
                                     tag='source', source_path=Path('source.txt'))
        stage = GrammarStep(prefer_expressions=True)
        reserved = ExcludeGrammarTokensStep(stage).process(stage.process(Artifact(raw)))
        for source, (_, surface) in zip(reserved.data, examples):
            with self.subTest(sentence=source.text):
                merged = combine_tokens_jmdict(source.tokens, self.jmdict)
                expression = next(t for t in merged if t['lemma'] == '目を覚ます')
                self.assertEqual(expression['surface'], surface)
                self.assertTrue(expression['dictionary_expression'])
                self.assertEqual(expression['components'][-1].lemma, 'さます' if 'さま' in surface else '覚ます')
                if surface.startswith('め'):
                    self.assertEqual(expression['components'][0].surface, 'がめ')

        for sentence in ['夢をさました。', '目がさめた。', '目を、さました。', '亀をさました。']:
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                self.assertNotIn('目を覚ます', [t['lemma'] for t in merged])
        tokens = tokenize_sentence('目をさました。')
        tokens[2]['grammar_reserved'] = True
        self.assertNotIn('目を覚ます', [t['lemma'] for t in combine_tokens_jmdict(tokens, self.jmdict)])

    def test_todome_wo_sasu_source_forms_and_boundaries(self):
        from pathlib import Path

        from src.Artifact import Artifact
        from src.Grammar import ExcludeGrammarTokensStep, GrammarStep
        from src.steps.TokenizeStep.index import tokenize_raw_sentences

        examples = [
            ('あの時、とどめを刺さなかった自分を悔いるのじゃ！', 'とどめを刺さ'),
            ('クレイラは、そのあと、…召喚魔法でとどめをさされた！！', 'とどめをささ'),
            ('CLOUDよ、ルーファウスにとどめをささなかったのか？', 'とどめをささ'),
            ('とどめを刺した。', 'とどめを刺し'),
            ('とどめをさす。', 'とどめをさす'),
        ]
        raw = tokenize_raw_sentences([text for text, _ in examples],
                                     tag='source', source_path=Path('source.txt'))
        stage = GrammarStep(prefer_expressions=True)
        reserved = ExcludeGrammarTokensStep(stage).process(stage.process(Artifact(raw)))
        for sentence, (_, surface) in zip(reserved.data, examples):
            with self.subTest(text=sentence.text):
                merged = combine_tokens_jmdict(sentence.tokens, self.jmdict)
                self.assertIn('とどめを刺す', [t['lemma'] for t in merged], repr(sentence.tokens))
                word = next(t for t in merged if t['lemma'] == 'とどめを刺す')
                self.assertEqual(word['surface'], surface)
                self.assertTrue(word['dictionary_expression'])
                self.assertEqual(word['analysis_rule'], 'jmdict_todome_wo_sasu')
                self.assertEqual(''.join(c.surface for c in word['components']), surface)
                self.assertEqual(len(word['components']), 3)
                self.assertEqual(''.join(t['surface'] for t in merged), sentence.text)
        for text in ('とどめが刺さった。', 'とどめを、刺した。',
                     'とどめを指した。', '針を刺した。', 'とどめを待った。'):
            with self.subTest(text=text):
                tokens = tokenize_sentence(text)
                merged = combine_tokens_jmdict(tokens, self.jmdict)
                self.assertNotIn('とどめを刺す', [t['lemma'] for t in merged])
                self.assertEqual(''.join(t['surface'] for t in merged), text)
        tokens = tokenize_sentence('とどめを刺した。')
        tokens[1]['grammar_reserved'] = True
        self.assertNotIn('とどめを刺す', [t['lemma'] for t in combine_tokens_jmdict(tokens, self.jmdict)])

    def test_mi_wo_kawasu_source_forms_and_boundaries(self):
        examples = [
            ('いつも通りまずは基本のみかわしきゃく。', 'みかわし'),
            ('これを着ると敵の攻撃からみをかわしやすくなりますよ。', 'みをかわし'),
            ('身を躱した。', '身を躱し'),
        ]
        for sentence, surface in examples:
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                expression = next(t for t in merged if t['lemma'] == '身をかわす')
                self.assertEqual(expression['surface'], surface)
                self.assertTrue(expression['dictionary_expression'])
                self.assertTrue(expression['components'])
                if surface == 'みかわし':
                    self.assertEqual(expression['components'][0].surface, 'のみ')
                    self.assertIn('の', [t['surface'] for t in merged])
        for sentence in ['基本のみかわした。', '身がかわした。', '身を、かわした。']:
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                self.assertNotIn('身をかわす', [t['lemma'] for t in merged])
        tokens = tokenize_sentence('身をかわした。')
        tokens[1]['grammar_reserved'] = True
        self.assertNotIn('身をかわす', [t['lemma'] for t in combine_tokens_jmdict(tokens, self.jmdict)])

    def test_pinto_kuru_inflections_preserve_source_evidence(self):
        for sentence, surface in [
            ('じゃが、氷刃の目的が今一つピンとこんのじゃ。', 'ピンとこん'),
            ('こわいって話を聞いてもなんかピンと来ないんだよね。', 'ピンと来'),
            ('ここで殺人なんて今いちピンと来ねえし、いまだに信じらんねえよ。', 'ピンと来'),
            ('ピンと来る。', 'ピンと来る'),
        ]:
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                expression = next(t for t in merged if t['lemma'] == 'ピンと来る')
                self.assertEqual(expression['surface'], surface)
                self.assertEqual(''.join(c.surface for c in expression['components']), surface)
                self.assertNotIn('ピンと', [t['lemma'] for t in merged])

        for sentence, expected in (('糸がピンと張る。', 'ピンと張る'),
                                   ('ピンと、来ない。', 'ピンと')):
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                self.assertNotIn('ピンと来る', [t['lemma'] for t in merged])
                self.assertIn(expected, [t['lemma'] for t in merged])

        tokens = tokenize_sentence('ピンと来ない。')
        tokens[2]['grammar_reserved'] = True
        self.assertNotIn('ピンと来る', [t['lemma'] for t in combine_tokens_jmdict(tokens, self.jmdict)])

    def test_empty_surface_punctuation_preserves_kuru_lemma(self):
        sentences = (
            'てっきり来るもんだと…来ないの？',
            'スコール「俺、ここでリノアを待ってるから…来てくれ',
            '…ピンチの…時には…来てくれるって約束したのに…',
        )
        tokenized = []
        for text in sentences:
            with self.subTest(text=text):
                raw = tokenize_sentence(text)
                self.assertTrue(any(not token['surface'] for token in raw))
                rejected = []
                merged = combine_tokens_jmdict(raw, self.jmdict, rejected=rejected)
                self.assertTrue(any(event['surface'] == '来'
                                    and event['reason'] == 'empty_surface_verb_lemma_conflict'
                                    for event in rejected))
                coming = [token for token in merged if token['surface'] == '来']
                self.assertEqual(len(coming), 1)
                self.assertEqual(coming[0]['lemma'], '来る')
                self.assertNotIn('来', [token['lemma'] for token in merged])
                tokenized.append(TokenizedSentence(text, 'fixture', Path('fixture.txt'), merged))

        word_stats, _ = build_word_stats(tokenized)
        self.assertEqual(word_stats['来る'].frequency, 4)
        self.assertEqual(word_stats['来る'].reading, 'くる')
        self.assertNotIn('来', word_stats)

    def test_empty_surface_match_preserves_private_pronoun(self):
        tokens = [
            {'surface': '', 'lemma': '.', 'base_form': '.', 'reading': '．',
             'pos': ('補助記号', '句点', '*', '*', '*', '*')},
            {'surface': '私', 'lemma': '私', 'base_form': '私', 'reading': 'し',
             'pos': ('名詞', '普通名詞', '一般', '*', '*', '*')},
        ]

        merged = combine_tokens_jmdict(tokens, self.jmdict)

        self.assertEqual([(token['surface'], token['lemma'], token['reading'])
                          for token in merged], [('私', '私', 'わたし')])
        word_stats, _ = build_word_stats([
            TokenizedSentence('私', 'fixture', Path('fixture.txt'), merged),
        ])
        self.assertEqual(word_stats['私'].frequency, 1)
        self.assertEqual(word_stats['私'].reading, 'わたし')

    def test_empty_surface_match_keeps_interjection_reading(self):
        text = '…いらっしゃい。'
        raw = tokenize_sentence(text)
        self.assertTrue(any(not token['surface'] for token in raw))

        merged = combine_tokens_jmdict(raw, self.jmdict)

        greeting = next(token for token in merged if token['surface'] == 'いらっしゃい')
        self.assertEqual(greeting['lemma'], 'いらっしゃい')
        self.assertEqual(greeting['reading'], 'いらっしゃい')

    def test_kiku_expressions_preserve_source_components(self):
        for sentence, word, surface in [
            ('そういう時は、気を利かせて多めに作るもんだろ。', '気を利かす', '気を利かせ'),
            ('頼れて、気が利いて、優しくて憧れちゃいます、桐条先輩。', '気が利く', '気が利い'),
            ('誰もナメた口利けねえぐらいの大物になってやる！', '口をきく', '口利け'),
            ('彼は口をきいた。', '口をきく', '口をきい'),
            ('気を利かした。', '気を利かす', '気を利かし'),
        ]:
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                expression = next(t for t in merged if t['lemma'] == word)
                self.assertEqual(expression['surface'], surface)
                self.assertEqual(''.join(c.surface for c in expression['components']), surface)
        for sentence, word in [('気が利息を生む。', '気が利く'),
                               ('口が利いた。', '口をきく'),
                               ('気を、利かせた。', '気を利かす')]:
            with self.subTest(sentence=sentence):
                self.assertNotIn(word, [t['lemma'] for t in
                                 combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)])
        tokens = tokenize_sentence('気が利いて。')
        tokens[1]['grammar_reserved'] = True
        self.assertNotIn('気が利く', [t['lemma'] for t in combine_tokens_jmdict(tokens, self.jmdict)])

    def test_omitted_object_particle_in_dictionary_expressions(self):
        for sentence, word, surface in [
            ('そうか男友達だから腹割んなきゃいけないんだ', '腹を割る', '腹割ん'),
            ('彼は口開いた。', '口を開く', '口開い'),
        ]:
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                expression = next(t for t in merged if t['lemma'] == word)
                self.assertEqual(expression['surface'], surface)
                self.assertEqual(''.join(c.surface for c in expression['components']), surface)
                self.assertEqual(expression['analysis_rule'], 'jmdict_omitted_object_particle')

    def test_omitted_particle_does_not_cross_boundaries_or_invent_entries(self):
        for sentence, forbidden in [('腹を割る。', '腹割る'),
                                    ('腹が割れた。', '腹を割る'),
                                    ('猫走った。', '猫を走る')]:
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                self.assertNotIn(forbidden, [t['lemma'] for t in merged])

        tokens = tokenize_sentence('口開いた。')
        tokens[1]['grammar_reserved'] = True
        merged = combine_tokens_jmdict(tokens, self.jmdict)
        self.assertNotIn('口を開く', [t['lemma'] for t in merged])
        self.assertIn('口を開く', [t['lemma'] for t in
                                  combine_tokens_jmdict(tokenize_sentence('口を開く。'), self.jmdict)])

    def test_tokenizer_construction_has_no_deprecation_warning(self):
        import warnings
        from unittest.mock import patch

        from src.steps.TokenizeStep import index as tokenize_step

        with (
            patch.object(tokenize_step, "_tokenizer", None),
            patch.object(tokenize_step, "_tokenizer_identity", None),
            warnings.catch_warnings(),
        ):
            warnings.simplefilter("error", DeprecationWarning)
            analyzer = tokenize_step.get_tokenizer(identity="deprecation-test")
            self.assertTrue(analyzer.tokenize("日本語", TOKENIZER_MODE))

    def test_sudachi_tokenizes_a_sentence_with_expected_metadata(self):
        tokens = tokenize_sentence("彼はすでに家に帰っている。")

        self.assertEqual(
            token_details(tokens),
            [
                ("彼", "彼", "かれ", ("代名詞", "*")),
                ("は", "は", "は", ("助詞", "係助詞")),
                ("すでに", "すでに", "すでに", ("副詞", "*")),
                ("家", "家", "いえ", ("名詞", "普通名詞")),
                ("に", "に", "に", ("助詞", "格助詞")),
                ("帰っ", "帰る", "かえる", ("動詞", "一般")),
                ("て", "て", "て", ("助詞", "接続助詞")),
                ("いる", "いる", "いる", ("動詞", "非自立可能")),
                ("。", "。", "。", ("補助記号", "句点")),
            ],
        )

    def test_merges_a_kana_only_word_split_by_sudachi(self):
        raw_tokens = tokenize_sentence("あまりにも静か。")
        merged_tokens = combine_tokens_jmdict(raw_tokens, self.jmdict)

        self.assertEqual([token["surface"] for token in raw_tokens], ["あまり", "に", "も", "静か", "。"])
        self.assertEqual(
            token_details(merged_tokens),
            [
                ("あまりにも", "あまりにも", "あまりにも", ("exp", "*")),
                ("静か", "静か", "しずか", ("形状詞", "一般")),
                ("。", "。", "。", ("補助記号", "句点")),
            ],
        )

    def test_merges_a_kana_only_noun_after_a_prefix(self):
        """Keep lexical kana nouns such as おまもり, not just まもり."""
        raw_tokens = tokenize_sentence("おまもりをください。")
        merged_tokens = combine_tokens_jmdict(raw_tokens, self.jmdict)

        self.assertEqual(
            [token["surface"] for token in raw_tokens],
            ["お", "まもり", "を", "ください", "。"],
        )
        self.assertEqual(
            [token["surface"] for token in merged_tokens],
            ["おまもり", "を", "ください", "。"],
        )
        self.assertEqual(merged_tokens[0]["lemma"], "おまもり")
        self.assertEqual(merged_tokens[0]["reading"], "おまもり")

    def test_prefers_complete_kana_nouns_over_embedded_short_nouns(self):
        cases = (
            ("このせつげんのさきに、ひょうへきのめいきゅうがあるんでちか。",
             {"せつげん", "めいきゅう"},
             {"このせつ", "げん", "めい", "きゅう"}),
            ("今、さげんがいいですよ。", {"さげん"}, {"げん", "げんが"}),
        )
        for sentence, expected, fragments in cases:
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                lemmas = [token["lemma"] for token in merged]
                self.assertTrue(expected.issubset(lemmas))
                self.assertTrue(fragments.isdisjoint(lemmas))

                words, _ = build_word_stats([
                    TokenizedSentence(sentence, "fixture", Path("fixture.txt"), merged),
                ])
                self.assertTrue(expected.issubset(words))
                self.assertTrue(fragments.isdisjoint(words))

        saigen, _ = build_word_stats([
            TokenizedSentence(
                "今、さげんがいいですよ。", "fixture", Path("fixture.txt"),
                combine_tokens_jmdict(tokenize_sentence("今、さげんがいいですよ。"), self.jmdict),
            ),
        ])
        definition = self.jmdict.get_most_common_definition(
            "さげん", component_counts=saigen["さげん"].component_counts,
        )
        self.assertIn("port (left side of vessel)", definition)

        setugen = combine_tokens_jmdict(
            tokenize_sentence("このせつげんのさきにある。"), self.jmdict,
        )
        setugen_words, _ = build_word_stats([
            TokenizedSentence(
                "このせつげんのさきにある。", "fixture", Path("fixture.txt"), setugen,
            ),
        ])
        snowfield_definition = self.jmdict.get_most_common_definition(
            "せつげん", component_counts=setugen_words["せつげん"].component_counts,
        )
        self.assertIn("snow field", snowfield_definition.lower())

        for word, expected_definition in (
            ("きんだん", "prohibition"),
            ("しんじゅう", "double suicide"),
        ):
            with self.subTest(word=word):
                merged = combine_tokens_jmdict(tokenize_sentence(word), self.jmdict)
                words, _ = build_word_stats([
                    TokenizedSentence(word, "fixture", Path("fixture.txt"), merged),
                ])
                self.assertIn(word, words)
                definition = self.jmdict.get_most_common_definition(
                    word, component_counts=words[word].component_counts,
                )
                self.assertIn(expected_definition, definition.lower())

    def test_suppresses_candidates_crossing_a_nonstandard_desu_ka_ending(self):
        cases = (
            ("だめでちか？", {"ちか"}),
            ("なんでちか？", {"ちか", "なんで"}),
            ("どうするんでちか？", {"ちか", "んで"}),
            ("ほんとうでちか？", {"ちか"}),
            ("さきにすすまなきゃだめでちか？", {"ちか"}),
            ("ここはあすとりあでちか？", {"ちか"}),
            ("だいじょうぶなんでちかね…？", {"ちか", "なんで"}),
            ("でも、いったいどういうしくみでくるくるしてるんでちかねぇ？", {"ちか", "んで"}),
            ("へんなたてものでち…いせきっていうんでちか？", {"ちか", "んで"}),
            ("またもしせめてきたら、どうするんでちか？", {"ちか", "んで"}),
            ("ぼーきゃくのしまでちか…、ずいぶんちっこいしまでちね？", {"ちか"}),
            ("なんでちか、このでっかいモグラしゃんは！", {"ちか", "なんで"}),
        )
        for sentence, excluded in cases:
            with self.subTest(sentence=sentence):
                raw = tokenize_sentence(sentence)
                chika = next(token for token in raw if token["surface"] == "ちか")
                self.assertEqual(chika["pos"][0], "副詞")

                merged = combine_tokens_jmdict(raw, self.jmdict)
                for lemma in excluded - {"ちか"}:
                    self.assertIn(lemma, [token["lemma"] for token in merged])
                words, _ = build_word_stats([
                    TokenizedSentence(sentence, "fixture", Path("fixture.txt"), merged),
                ])
                self.assertTrue(excluded.isdisjoint(words))

    def test_nonstandard_ending_filter_keeps_ordinary_chika_and_de_merges(self):
        for sentence, expected in (
            ("ちかにあるどうくつ", "ちか"),
            ("ちかへおりる", "ちか"),
            ("地下に隠された宝物", "地下"),
        ):
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                words, _ = build_word_stats([
                    TokenizedSentence(sentence, "fixture", Path("fixture.txt"), merged),
                ])
                self.assertIn(expected, words)

        for sentence, expected in (
            ("なんであたしなんかに親切にしてくれるの？", "なんで"),
            ("あとでネジしめとくんで、気にしないでください！", "んで"),
        ):
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                words, _ = build_word_stats([
                    TokenizedSentence(sentence, "fixture", Path("fixture.txt"), merged),
                ])
                self.assertIn(expected, words)

    def test_exported_candidates_keep_dictionary_noun_and_exclude_false_ending_examples(self):
        texts = (
            "ここはあすとりあでちか？",
            "だいじょうぶなんでちかね…？",
            "でも、いったいどういうしくみでくるくるしてるんでちかねぇ？",
            "ぼーきゃくのしまでちか…、ずいぶんちっこいしまでちね？",
            "なんでちか、このでっかいモグラしゃんは！",
            "ちかにあるどうくつ",
            "ちかへおりる",
            "地下に隠された宝物",
            "地下活動を続ける",
            "東京へ行く",
        )
        source = Path("fixture.txt")
        tokenized = [
            TokenizedSentence(text, "fixture", source,
                              combine_tokens_jmdict(tokenize_sentence(text), self.jmdict))
            for text in texts
        ]
        with tempfile.TemporaryDirectory() as temporary_directory:
            output_path = Path(temporary_directory) / "candidates.csv"
            artifact = Pipeline([
                BuildWordStatsStep(dictionary_path=self.jmdict.xml_path),
                FilterFrequencyStep(
                    min_frequency=1, keep_percent=100, min_frequency_per_source=1.0,
                ),
                AttachSentencesStep(),
                WriteOutputStep(output_path),
            ]).run(Artifact(tokenized))
            with output_path.open(encoding="utf-8", newline="") as stream:
                rows = list(csv.reader(stream))

        self.assertIn("ちか", artifact.data)
        self.assertIn("地下活動", artifact.data)
        self.assertNotIn("東京", artifact.data)
        self.assertEqual(
            {sentence.text for sentence in artifact.data["ちか"].sentences},
            {"ちかにあるどうくつ", "ちかへおりる"},
        )
        self.assertEqual(
            [sentence.text for sentence in artifact.data["地下活動"].sentences],
            ["地下活動を続ける"],
        )

        exported = {row[1]: row for row in rows}
        self.assertIn("地下活動", exported)
        self.assertIn("<span class='highlight'>地下活動</span>を続ける", exported["地下活動"][8])
        self.assertIn("ちか", exported)
        self.assertIn("<span class='highlight'>ちか</span>にあるどうくつ", exported["ちか"][8])
        self.assertIn("<span class='highlight'>ちか</span>へおりる", exported["ちか"][8])
        self.assertNotIn("ここはあすとりあでちか？", exported["ちか"][8])
        self.assertNotIn("だいじょうぶなんでちかね", exported["ちか"][8])
        self.assertNotIn("どういうしくみでくるくるしてるんでちかねぇ", exported["ちか"][8])
        self.assertNotIn("ぼーきゃくのしまでちか", exported["ちか"][8])
        self.assertNotIn("なんでちか、このでっかいモグラしゃんは", exported["ちか"][8])

    def test_short_kana_noun_is_not_extracted_from_dialectal_auxiliary_suffix_run(self):
        sentence = "だげんどもな、勉強を神様頼りにしてたら出来るものも出来なくなるっぺ。"
        merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
        words, _ = build_word_stats([
            TokenizedSentence(sentence, "fixture", Path("fixture.txt"), merged),
        ])

        self.assertNotIn("げん", words)
        self.assertIn("勉強", words)

    def test_short_kana_and_kanji_words_remain_when_supported_standalone(self):
        kana_sentence = "げんを信じる。"
        kana_merged = combine_tokens_jmdict(tokenize_sentence(kana_sentence), self.jmdict)
        kana_words, _ = build_word_stats([
            TokenizedSentence(kana_sentence, "fixture", Path("fixture.txt"), kana_merged),
        ])
        self.assertIn("げん", kana_words)

        kanji_sentence = "彼の言を信じる。"
        kanji_merged = combine_tokens_jmdict(tokenize_sentence(kanji_sentence), self.jmdict)
        kanji_words, _ = build_word_stats([
            TokenizedSentence(kanji_sentence, "fixture", Path("fixture.txt"), kanji_merged),
        ])
        self.assertIn("言", kanji_words)
        self.assertNotIn("げん", kanji_words)

    def test_prenominal_kano_requires_attributive_source_analysis(self):
        reported = (
            "古風車に向かうかの。",
            "シャール殿に会うとするかの。",
            "また焼いてみるとするかの。",
        )
        particle_controls = (
            "まるで夢であるかのように話した。",
            "彼が来るかの判断",
            "どこかの人物",
        )
        for text in (*reported, *particle_controls):
            with self.subTest(text=text):
                raw = tokenize_sentence(text)
                pair_index = next(
                    i for i in range(len(raw) - 1)
                    if (raw[i]["surface"], raw[i + 1]["surface"]) == ("か", "の")
                )
                pair = raw[pair_index:pair_index + 2]
                self.assertEqual([token["pos"][0] for token in pair], ["助詞", "助詞"])
                if text in reported:
                    self.assertEqual([token["pos"][1] for token in pair], ["終助詞", "終助詞"])

                rejected = []
                merged = combine_tokens_jmdict(raw, self.jmdict, rejected=rejected)
                self.assertNotIn("かの", [token["lemma"] for token in merged])
                if text == "まるで夢であるかのように話した。":
                    self.assertIn("かのように", [token["lemma"] for token in merged])
                if text in reported or text == "彼が来るかの判断":
                    self.assertIn(
                        "prenominal_entry_from_particle_sequence",
                        [event["reason"] for event in rejected if event["surface"] == "かの"],
                    )
                words, _ = build_word_stats([
                    TokenizedSentence(text, "fixture", Path("fixture.txt"), merged),
                ])
                self.assertNotIn("かの", words)

        attributive = ("かの有名な勇者", "かの地", "かの人物")
        sentences = []
        for text in attributive:
            raw = tokenize_sentence(text)
            token = next(token for token in raw if token["surface"] == "かの")
            self.assertEqual(token["pos"][0], "連体詞")
            sentences.append(TokenizedSentence(
                text, "fixture", Path("fixture.txt"), combine_tokens_jmdict(raw, self.jmdict),
            ))

        words, _ = build_word_stats(sentences)
        self.assertEqual(words["かの"].frequency, 2)
        self.assertEqual(words["かの地"].frequency, 1)
        Pipeline([AddDefinitionsStep()]).run(Artifact(words))
        self.assertTrue(words["かの"].jmdict_definition)
        self.assertTrue(words["かの"].definition)
        self.assertTrue(words["かの地"].jmdict_definition)

    def test_merges_a_mixed_script_compound_without_touching_grammar(self):
        raw_tokens = tokenize_sentence("機械じかけの扉。")
        merged_tokens = combine_tokens_jmdict(raw_tokens, self.jmdict)

        self.assertEqual([token["surface"] for token in raw_tokens], ["機械", "じかけ", "の", "扉", "。"])
        self.assertEqual(
            token_details(merged_tokens),
            [
                ("機械じかけ", "機械じかけ", "きかいじかけ", ("exp", "*")),
                ("の", "の", "の", ("助詞", "格助詞")),
                ("扉", "扉", "とびら", ("名詞", "普通名詞")),
                ("。", "。", "。", ("補助記号", "句点")),
            ],
        )

    def test_preserves_the_source_surface_when_merging_inflected_tokens(self):
        raw_tokens = tokenize_sentence("おまちください。")
        merged_tokens = combine_tokens_jmdict(raw_tokens, self.jmdict)

        self.assertEqual(merged_tokens[0]["surface"], "おまち")
        self.assertEqual(merged_tokens[0]["lemma"], "おまち")
        self.assertNotIn("おまつ", [token["lemma"] for token in merged_tokens])

    def test_recovers_split_nouns_from_suspended_example_sentences(self):
        cases = [
            ("さあ、さいだんのマナの種子に聖剣をかかげてみなさい。", "さいだん", "さい"),
            ("ラライのガケさいだんの形と像の形が合わないようだ。", "さいだん", "さい"),
            ("言っのはんていは王様アーと王女様それと私コック長バの３人によるたすうけつで行いますペタペ", "はんてい", "はん"),
            ("まさかメディばあさんが賢者の末裔だったとはおどろきでがす。", "ばあさん", "ばあ"),
            ("ローラばあさんはむかし酒場の歌ひめをやっとったんじゃ。", "ばあさん", "ばあ"),
            ("私のことを助けが必要なおばあちゃんと思ったかい？", "ばあちゃん", "ばあ"),
            ("言っには、おにい様あだけでなくみなさんの命もかかっていますの！", "みなさん", "みな"),
            ("なんだかあのおっさんにいいように使われてるでがすなあ。", "おっさん", "おっ"),
            ("悪いやつらには、ないしょだよおじいちゃんは、お城の東にある、神殿にいるのさ。", "おじいちゃん", "じい"),
            ("じょっじょうちゃん…ぼうは、ぼうはいかん！", "じょうちゃん", "じょう"),
            ("しかし…じょうちゃんはめつきが悪いぞそんなんじゃ男にもてんぞNAME:03", "じょうちゃん", "じょう"),
        ]
        for sentence, expected, fragment in cases:
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                self.assertIn(expected, [token["lemma"] for token in merged])
                self.assertNotIn(fragment, [token["lemma"] for token in merged])
                token = next(t for t in merged if t["lemma"] == expected)
                self.assertEqual("".join(c.surface for c in token["components"]), expected)

    def test_interrogative_itsu_ni_before_naru_forms_is_not_merged_as_ichi_ni(self):
        cases = (
            "いつになるのかわからない。",
            "いつになろうと師匠からは学ぶことがあるよ。",
            "いつになるかわからない。",
            "いつになったか分からない。",
            "いつになれば会えるのだろう。",
        )
        for sentence in cases:
            with self.subTest(sentence=sentence):
                raw = tokenize_sentence(sentence)
                start = next(i for i, token in enumerate(raw) if token["surface"] == "いつ")
                self.assertEqual(raw[start]["pos"][0], "代名詞")
                self.assertEqual(raw[start + 1]["surface"], "に")
                self.assertEqual(tuple(raw[start + 1]["pos"][:2]), ("助詞", "格助詞"))
                self.assertEqual(raw[start + 2]["lemma"], "なる")
                self.assertEqual(raw[start + 2]["pos"][0], "動詞")

                rejected = []
                merged = combine_tokens_jmdict(raw, self.jmdict, rejected=rejected)
                self.assertNotIn("いつに", [token["lemma"] for token in merged])
                self.assertTrue(any(
                    event["surface"] == "いつに"
                    and event["reason"] == "interrogative_ni_before_naru"
                    for event in rejected
                ))

    def test_legitimate_ichi_ni_and_other_interrogative_particle_entries_remain(self):
        sentence = "成功は一に努力にかかっている。"
        merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
        ichi_ni = next(token for token in merged if token["surface"] == "一に")
        self.assertEqual("".join(component.surface for component in ichi_ni["components"]), "一に")
        words, _ = build_word_stats([
            TokenizedSentence(sentence, "fixture", Path("fixture.txt"), merged),
        ])
        self.assertIn("一に", words)

        sentence = "いつから始まるのか。"
        merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
        self.assertIn("いつから", [token["lemma"] for token in merged])

    def test_neighboring_grammar_and_standalone_words_remain(self):
        cases = [
            ("そんなことしてみろ。", "こと", "ことし"),
            ("できないし困る。", "ない", "ないし"),
            ("ないしは別の方法だ。", ("ないし", "ないしは"), None),
            ("ことしは良い年になる。", "ことし", None),
            ("行かないでください。", "ないで", None),
            ("おまちください。", "おまち", "おまつ"),
        ]
        for sentence, expected, forbidden in cases:
            with self.subTest(sentence=sentence):
                merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
                lemmas = [token["lemma"] for token in merged]
                self.assertTrue(any(item in lemmas for item in (expected if isinstance(expected, tuple) else (expected,))))
                if forbidden:
                    self.assertNotIn(forbidden, lemmas)

    def test_mixed_spelling_of_ikkoku_wo_arasou(self):
        sentence = '関係のないものを巻き込みたくはないが今は姫さまの命がかかる一刻をあらそう事態…'
        merged = combine_tokens_jmdict(tokenize_sentence(sentence), self.jmdict)
        expression = next(t for t in merged if t['lemma'] == '一刻を争う')
        self.assertEqual(expression['surface'], '一刻をあらそう')
        self.assertEqual(''.join(c.surface for c in expression['components']), expression['surface'])
        self.assertEqual(expression['reading'], 'いっこくをあらそう')
        self.assertNotIn('あらそう', [t['lemma'] for t in merged])
        self.assertIn('事態', [t['lemma'] for t in merged])
        for text, expected in [('一刻を争う。', '一刻を争う'),
                               ('優勝をあらそう。', 'あらそう')]:
            with self.subTest(text=text):
                self.assertIn(expected, [t['lemma'] for t in combine_tokens_jmdict(tokenize_sentence(text), self.jmdict)])

    def test_does_not_turn_negative_grammar_into_the_unrelated_word_nushi(self):
        raw_tokens = tokenize_sentence("少なくとも歓迎できる事態ではありませんし。")
        merged_tokens = combine_tokens_jmdict(raw_tokens, self.jmdict)

        self.assertNotIn("ぬし", [token["lemma"] for token in merged_tokens])

    def test_inflected_adjective_expressions_merge_to_the_dictionary_form(self):
        cases = (
            ('途方もなく強大な力', '途方もなく', '途方もない'),
            ('途方もなく長い年月', '途方もなく', '途方もない'),
            ('途方もない金額', '途方もない', '途方もない'),
            ('途方もなかった', '途方もなかった', '途方もない'),
            ('途方に暮れる', '途方に暮れる', '途方に暮れる'),
            ('途方という言葉の意味', '途方', '途方'),
            ('とんでもなく長い話', 'とんでもなく', 'とんでもない'),
            ('言うまでもなかった事実', '言うまでもなかった', '言うまでもない'),
            ('言うまでもなく当然だ', '言うまでもなく', '言うまでもなく'),
        )
        tokenized = []
        for text, expression_surface, expected_lemma in cases:
            with self.subTest(text=text):
                raw_tokens = tokenize_sentence(text)
                if expression_surface == '途方もなく':
                    self.assertIn(
                        ('なく', 'ない', '形容詞', '連用形-一般'),
                        [(t['surface'], t['lemma'], t['pos'][0], t['pos'][5])
                         for t in raw_tokens],
                    )
                if expression_surface == '途方もなかった':
                    self.assertIn(
                        ('なかっ', 'ない', '形容詞', '連用形-促音便'),
                        [(t['surface'], t['lemma'], t['pos'][0], t['pos'][5])
                         for t in raw_tokens],
                    )
                merged_tokens = combine_tokens_jmdict(raw_tokens, self.jmdict)
                expression = next(
                    token for token in merged_tokens
                    if token['surface'] == expression_surface
                )
                self.assertEqual(expression['lemma'], expected_lemma)
                self.assertEqual(expression['base_form'], expected_lemma)
                components = expression.get('components')
                if components:
                    self.assertEqual(
                        ''.join(component.surface for component in components),
                        expression_surface,
                    )
                else:
                    self.assertEqual(expression['surface'], expression_surface)
                tokenized.append(TokenizedSentence(
                    text, 'fixture', Path('fixture.txt'), merged_tokens,
                ))

                if text in {
                    '途方もなく強大な力',
                    '途方もなく長い年月',
                    '途方もない金額',
                    '途方もなかった',
                    '途方に暮れる',
                }:
                    local_words, _ = build_word_stats([tokenized[-1]])
                    expected_word = '途方もない' if text.startswith('途方もな') else '途方に暮れる'
                    self.assertIn(expected_word, local_words)
                    self.assertNotIn('途方', local_words)
                    if expected_word == '途方もない':
                        self.assertNotIn('ない', local_words)

        words, sentences = build_word_stats(tokenized)
        self.assertEqual(words['途方もない'].frequency, 4)
        standalone_words, _ = build_word_stats([tokenized[5]])
        self.assertIn('途方', standalone_words)
        self.assertEqual(standalone_words['途方'].frequency, 1)
        self.assertEqual(words['途方に暮れる'].frequency, 1)
        self.assertEqual(words['とんでもない'].frequency, 1)
        self.assertIn('言うまでもない', words)
        self.assertIn('言うまでもなく', words)

        from src.steps.AddDefinitionsStep.index import add_and_filter_for_definitions
        resolved, _, _ = add_and_filter_for_definitions(
            words, lambda *args: None, None,
            sentences=sentences, tokenized=tokenized,
        )
        self.assertEqual(
            self.jmdict.select_definition_entry(
                '途方もない', words['途方もない'].component_counts,
            )['ent_seq'],
            '1444940',
        )
        self.assertEqual(
            self.jmdict.select_definition_entry(
                '途方に暮れる', words['途方に暮れる'].component_counts,
            )['ent_seq'],
            '1854560',
        )
        self.assertEqual(
            self.jmdict.select_definition_entry(
                '言うまでもなく', words['言うまでもなく'].component_counts,
            )['ent_seq'],
            '2067940',
        )
        self.assertTrue(resolved['途方もない'].jmdict_definition)
        self.assertIn('extraordinary', resolved['途方もない'].definition)


if __name__ == "__main__":
    unittest.main()
