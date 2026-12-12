import tempfile
import unittest
from pathlib import Path

from src.JMDict import JMDict
from src.ResolveDictionaryOccurrences import resolve_cards
from src.steps.BuildWordStatsStep.index import build_word_stats
from src.steps.TokenizeStep.index import (
    TOKENIZER_MODE,
    get_tokenizer,
    sudachi_node_to_dict,
)
from src.TokenizedSentence import TokenizedSentence

OKURU_DICTIONARY = """<JMdict>
  <entry>
    <ent_seq>1000010</ent_seq>
    <k_ele><keb>送る</keb></k_ele>
    <r_ele><reb>おくる</reb></r_ele>
    <sense><pos>Godan verb with ru ending</pos><pos>transitive verb</pos><gloss>to send</gloss></sense>
    <sense><pos>Godan verb with ru ending</pos><pos>transitive verb</pos><gloss>to escort (a person)</gloss></sense>
  </entry>
  <entry>
    <ent_seq>1000020</ent_seq>
    <k_ele><keb>贈る</keb></k_ele>
    <r_ele><reb>おくる</reb></r_ele>
    <sense><pos>Godan verb with ru ending</pos><pos>transitive verb</pos><gloss>to give (as a gift); to present</gloss></sense>
    <sense><pos>Godan verb with ru ending</pos><pos>transitive verb</pos><gloss>to confer; to award</gloss></sense>
  </entry>
</JMdict>"""


def tokenize_with_word_stats(text):
    tokens = [sudachi_node_to_dict(node)
              for node in get_tokenizer().tokenize(text, TOKENIZER_MODE)]
    source = TokenizedSentence(text, "fixture", Path("fixture.txt"), tokens)
    words, sentences = build_word_stats([source])
    return source, words, sentences


class OkuruHomographTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)
        path = Path(self.temp_dir.name) / "jmdict.xml"
        path.write_text(OKURU_DICTIONARY, encoding="utf-8")
        self.dictionary = JMDict(path)

    def resolve(self, text):
        source, words, sentences = tokenize_with_word_stats(text)
        self.assertIn("おくる", words)
        result = resolve_cards(self.dictionary, {"おくる": words["おくる"]},
                               sentences, [source], 2, 2)["おくる"]
        return words["おくる"], result

    def test_transport_and_shipping_contexts_select_send_entry(self):
        for text in (
            "オレをマタンゴ王国までおくってくれや",
            "さいごの魔法でおもてにおくってやろうかい",
            "駅までおくってくれる",
            "彼を駅までおくっとけ",
            "荷物をおくる",
        ):
            with self.subTest(text=text):
                stats, result = self.resolve(text)
                selection = self.dictionary.select_contextual_entry(
                    "おくる", stats.component_counts)
                self.assertIsNotNone(selection)
                self.assertEqual([k["form"] for k in selection[0]["kanji"]], ["送る"])
                self.assertEqual(result.confirmed, 1)
                self.assertEqual(result.unresolved, 0)
                self.assertTrue(any("to send" in sense.glosses or "to escort (a person)" in sense.glosses
                                    for group in result.groups for sense in group.senses))

    def test_explicit_gifts_and_awards_select_gift_entry(self):
        for text, expected_gloss in (
            ("賞をおくる", "to confer; to award"),
            ("誕生日にプレゼントをおくる", "to give (as a gift); to present"),
        ):
            with self.subTest(text=text):
                stats, result = self.resolve(text)
                selection = self.dictionary.select_contextual_entry(
                    "おくる", stats.component_counts)
                self.assertIsNotNone(selection)
                self.assertEqual([k["form"] for k in selection[0]["kanji"]], ["贈る"])
                self.assertEqual(result.confirmed, 1)
                self.assertEqual(result.unresolved, 0)
                self.assertTrue(any(expected_gloss in sense.glosses
                                    for group in result.groups for sense in group.senses))

    def test_recipient_and_ambiguous_object_do_not_select_a_homograph(self):
        for text in (
            "彼に花をおくる",
            "あの兵士には爆弾でもおくっとけ",
        ):
            with self.subTest(text=text):
                stats, result = self.resolve(text)
                self.assertIsNone(self.dictionary.select_contextual_entry(
                    "おくる", stats.component_counts))
                self.assertIsNone(self.dictionary.get_most_common_definition(
                    "おくる", component_counts=stats.component_counts))
                self.assertEqual(result.confirmed, 0)
                self.assertEqual(result.unresolved, 1)
                self.assertEqual(result.groups, ())
                component, = next(iter(stats.component_counts))
                self.assertEqual(component.lemma, "おくる")
                if "おくっとけ" in text:
                    self.assertEqual(component.surface, "おくっ")


if __name__ == "__main__":
    unittest.main()
