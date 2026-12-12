import json
import tempfile
import unittest
from copy import deepcopy
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

from src.Artifact import Artifact
from src.DictionaryResolution import DirectResolver
from src.JMDict import JMDict
from src.Pipeline import Pipeline
from src.steps.AddDefinitionsStep.index import AddDefinitionsStep
from src.steps.AddWordsToAnkiStep.index import export_words_to_anki, word_to_anki_fields
from src.steps.AddWordsToAnkiStep.meaning_updates import protect_meaning_fields
from src.steps.AttachSentencesStep.index import AttachSentencesStep
from src.steps.BuildWordStatsStep.index import BuildWordStatsStep
from src.steps.FilterFrequencyStep.index import FilterFrequencyStep
from src.steps.MergeTokensStep.merger import combine_tokens_jmdict
from src.steps.TokenizeStep.index import tokenize_raw_sentences
from src.TokenCache import TokenCache
from src.TokenizedSentence import TokenizedSentence
from src.TokenProvenance import token_components

VERB_POS = ("動詞", "一般", "*", "*", "五段-ラ行", "終止形-一般")
ARCHIVED_KANA = "前の車両に順々にうつっていけばやりすごせるわ！"
ARCHIVED_WRITTEN = "前の車両に順々に移っていけば作戦通りにいく計算よ"
UNMATCHED_KANA = "んでもって、部屋がナント個室にうつったってわけよ。"
ARCHIVED_SMELL = "ニオイがうつってしまったのかも…コロボックルMそうか！"


def entry(seq, spelling, reading, pos, *glosses):
    senses = "".join(f"<sense><pos>{pos}</pos><gloss>{gloss}</gloss></sense>" for gloss in glosses)
    return (f"<entry><ent_seq>{seq}</ent_seq><k_ele><keb>{spelling}</keb></k_ele>"
            f"<r_ele><reb>{reading}</reb></r_ele>{senses}</entry>")


def token(surface, lemma, reading, pos):
    return {"surface": surface, "lemma": lemma, "base_form": lemma, "reading": reading, "pos": pos if len(pos) > 1 else (*pos, "一般")}


def line(*tokens, origin="source"):
    return TokenizedSentence("".join(item["surface"] for item in tokens), "fixture", Path(origin), list(tokens))


class DictionaryOccurrenceTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "dictionary.xml"
        entries = [
            entry(10, "移る", "うつる", "Godan verb with 'ru' ending", "move", "spread"),
            entry(20, "写る", "うつる", "Godan verb with 'ru' ending", "be photographed"),
            entry(30, "映る", "うつる", "Godan verb with 'ru' ending", "be reflected"),
            entry(40, "漸く", "ようやく", "adverb", "finally"),
            entry(50, "要約", "ようやく", "noun (common)", "summary"),
            entry(60, "要略", "ようやく", "noun (common)", "summary"),
            entry(70, "要訳", "ようやく", "noun (common)", "summary", "translation"),
        ]
        self.path.write_text("<JMdict>" + "".join(entries) + "</JMdict>", encoding="utf-8")
        self.dictionary = JMDict(self.path)

    def build(self, sentences):
        steps = [BuildWordStatsStep(), FilterFrequencyStep(1, keep_percent=100, min_frequency_per_source=0)]
        return Pipeline(steps).run(Artifact(sentences))

    def resolve(self, artifact, **settings):
        with patch("src.steps.AddDefinitionsStep.index.get_jmdict", return_value=self.dictionary):
            return Pipeline([AddDefinitionsStep(diagnostics=True, **settings), AttachSentencesStep()]).run(artifact).data

    def archived(self, texts, origin="source"):
        raw = tokenize_raw_sentences(list(texts), tag="fixture", source_path=Path(origin))
        return [replace(sentence, tokens=combine_tokens_jmdict(sentence.tokens, self.dictionary))
                for sentence in raw]

    def test_archived_counterpart_and_distinct_card_identity(self):
        lines = (ARCHIVED_KANA, ARCHIVED_WRITTEN, UNMATCHED_KANA, ARCHIVED_SMELL,
                 "写真に写った顔がよく見える。", "画面に映った顔がよく見える。")
        stats = self.resolve(self.build(self.archived(lines)))
        self.assertTrue({"うつる", "移る", "写る", "映る"}.issubset(stats))
        kana = stats["うつる"]
        result = kana.dictionary_resolution
        self.assertEqual((kana.frequency, result.confirmed, result.unresolved, result.conflicting), (3, 1, 2, 0))
        self.assertEqual(result.strategy_counts["direct"], {"attempted": 3, "confirmed": 0})
        self.assertEqual(result.strategy_counts["written_context"], {"attempted": 2, "confirmed": 1})
        self.assertEqual(result.groups[0].entry_ids, {"10"})
        self.assertEqual([s.text for s in kana.sentences], [ARCHIVED_KANA])
        self.assertEqual(stats["写る"].definition, "be photographed")
        self.assertEqual(stats["映る"].definition, "be reflected")
        self.assertIsNone(stats["移る"].dictionary_resolution)
        self.assertIn("title='Meaning 1'", word_to_anki_fields("うつる", kana)["Sentence"])

    def test_context_abstains_on_conflict_and_does_not_cross_files(self):
        conflicting = ARCHIVED_WRITTEN.replace("移っ", "写っ")
        for sentences, count in (
            (self.archived([ARCHIVED_KANA, ARCHIVED_WRITTEN, conflicting]), 1),
            (self.archived([ARCHIVED_KANA]) + self.archived([ARCHIVED_WRITTEN], "another-file"), 0),
        ):
            with self.subTest(conflicts=count):
                kana = self.resolve(self.build(sentences))["うつる"]
                self.assertEqual(kana.dictionary_resolution.conflicting, count)
                self.assertEqual(kana.dictionary_resolution.unresolved, 1)
                self.assertTrue(kana.needs_review)
                self.assertEqual(kana.sentences, [])

    def test_context_is_bounded_and_rebuilt_from_cached_tokens(self):
        texts = [ARCHIVED_KANA, ARCHIVED_WRITTEN]
        cold = self.archived(texts)
        origin = cold[0].origin
        cache = TokenCache(self.path.parent, 'fixture')
        cache.put(texts, [s.tokens for s in cold], source=origin)
        cached = [replace(s, tokens=tokens) for s, tokens in zip(cold, cache.load(texts, source=origin))]
        first = self.resolve(self.build(cold))['うつる']
        again = self.resolve(self.build(cached))['うつる']
        self.assertEqual(word_to_anki_fields('うつる', first), word_to_anki_fields('うつる', again))
        self.assertEqual(first.dictionary_resolution.confirmed, 1)
        shorter_input = self.resolve(self.build(cached[:1]))['うつる']
        wider_context = self.resolve(self.build(cached), context_tokens_after=4)['うつる']
        for stats in (shorter_input, wider_context):
            self.assertEqual(stats.dictionary_resolution.unresolved, 1)
            self.assertEqual(stats.dictionary_resolution.confirmed, 0)

    def test_inferred_kanji_is_preserved_as_provenance_without_verification(self):
        verbs = [
            line(token("うつる", "移る", "うつる", VERB_POS)),
            line(token("写る", "写る", "うつる", VERB_POS)),
        ]
        stats = self.resolve(self.build(verbs))
        inferred = stats["移る"].dictionary_resolution
        audit = inferred.occurrence_diagnostics[0]
        self.assertEqual(audit["source_surfaces"], ["うつる"])
        self.assertEqual(audit["inferred_forms"], ["移る"])
        self.assertEqual(audit["unconfirmed"], ["10", "20", "30"])
        self.assertEqual(inferred.confirmed, 0)
        self.assertTrue(stats["移る"].needs_review)
        self.assertEqual(stats["写る"].definition, "be photographed")

    def test_hikyou_senses_use_occurrence_context_and_keep_ambiguous_predicates_unresolved(self):
        entries = [
            """<entry><ent_seq>1482710</ent_seq><k_ele><keb>卑怯</keb></k_ele>
            <r_ele><reb>ひきょう</reb></r_ele><sense>
            <pos>adjectival nouns or quasi-adjectives (keiyodoshi)</pos>
            <pos>noun (common) (futsuumeishi)</pos><gloss>cowardly</gloss><gloss>unfair</gloss>
            </sense></entry>""",
            """<entry><ent_seq>1484020</ent_seq><k_ele><keb>秘境</keb></k_ele>
            <r_ele><reb>ひきょう</reb></r_ele><sense><pos>noun (common) (futsuumeishi)</pos>
            <gloss>unexplored region</gloss><gloss>secluded region</gloss><gloss>place off the beaten track</gloss>
            </sense></entry>""",
            """<entry><ent_seq>2837179</ent_seq><k_ele><keb>比興</keb></k_ele>
            <r_ele><reb>ひきょう</reb></r_ele><sense><pos>noun (common) (futsuumeishi)</pos>
            <gloss>comparison</gloss></sense><sense><pos>noun (common) (futsuumeishi)</pos>
            <pos>archaic/formal form of na-adjective</pos><gloss>cowardly</gloss></sense></entry>""",
            entry(1518080, "訪れる", "おとずれる", "Ichidan verb", "to visit", "to call on"),
            entry(1302750, "山奥", "やまおく", "noun (common) (futsuumeishi)", "mountain recesses"),
            entry(1527770, "未知", "みち", "noun (common) (futsuumeishi)", "unknown"),
            entry(1527780, "探検", "たんけん", "noun (common) (futsuumeishi)", "exploration", "expedition"),
        ]
        self.path.write_text("<JMdict>" + "".join(entries) + "</JMdict>", encoding="utf-8")
        self.dictionary = JMDict(self.path)
        texts = [
            "１人で逃げちゃひきょうだもんよ！",
            "でもこのまま逃げるのはひきょうだと思わないか",
            "とちゅうでにげるのはひきょうだぞ！",
            "ひきょうな手を使う。",
            "山奥のひきょうを訪れる。",
            "未知のひきょうを探検する。",
            "ひきょうだ。",
        ]
        sentences = self.archived(texts)
        target = next(token for token in sentences[0].tokens if token["surface"] == "ひきょう")
        component = token_components(target)[0]
        self.assertEqual(component.normalized_form, "卑怯")
        stats = self.resolve(self.build(sentences))["ひきょう"]
        result = stats.dictionary_resolution
        self.assertEqual((result.total, result.confirmed, result.unresolved, result.conflicting), (7, 6, 1, 0))
        group_counts = {next(iter(group.entry_ids)): group.frequency for group in result.groups}
        self.assertEqual(group_counts, {"1482710": 4, "1484020": 2})
        self.assertEqual(result.strategy_counts["source_context"], {"attempted": 6, "confirmed": 6})
        ambiguous = next(row for row in result.occurrence_diagnostics if row["source_surfaces"] == ["ひきょう"]
                         and row["confirmed"] is None)
        self.assertEqual(ambiguous["unconfirmed"], ["1482710", "1484020", "2837179"])

    def test_na_adjective_context_requires_an_independent_token_analysis(self):
        def adjective_entry(seq, spelling, reading, gloss):
            return (f"<entry><ent_seq>{seq}</ent_seq><k_ele><keb>{spelling}</keb></k_ele>"
                    f"<r_ele><reb>{reading}</reb></r_ele><sense>"
                    "<pos>adjectival nouns or quasi-adjectives (keiyodoshi)</pos>"
                    "<pos>noun (common) (futsuumeishi)</pos>"
                    f"<gloss>{gloss}</gloss></sense></entry>")

        entries = [
            adjective_entry(9101, "壮", "そう", "vibrancy"),
            entry(9102, "草", "そう", "noun (common) (futsuumeishi)", "grass"),
            adjective_entry(9201, "勝手", "かって", "selfishness"),
            entry(9202, "勝手", "かって", "noun (common) (futsuumeishi)", "household"),
            adjective_entry(9301, "斯様", "かよう", "such"),
            adjective_entry(9302, "可様", "かよう", "such"),
        ]
        self.path.write_text("<JMdict>" + "".join(entries) + "</JMdict>", encoding="utf-8")
        self.dictionary = JMDict(self.path)

        def resolve_occurrence(text, target_surface):
            sentence = tokenize_raw_sentences([text], tag="fixture", source_path=Path("source"))[0]
            target_index = next(i for i, item in enumerate(sentence.tokens)
                                if item["surface"] == target_surface)
            target = sentence.tokens[target_index]
            component = token_components(target)[0]
            left = tuple(part for item in sentence.tokens[:target_index] for part in token_components(item))
            right = tuple(part for item in sentence.tokens[target_index + 1:] for part in token_components(item))
            candidates = {str(item["ent_seq"]): item for item in self.dictionary.lookup_word(target_surface)}
            return DirectResolver(self.dictionary).resolve(
                target_surface, candidates, target_surface, (component,), aligned=True,
                source_context=(left, right))

        hearsay = resolve_occurrence("随分楽しいそうな声", "そう")
        verbal_construction = resolve_occurrence("見るかってなもんよ", "かって")
        valid_modifier = resolve_occurrence("かような不思議な家臣", "かよう")
        self.assertEqual({match.entry_id for match in hearsay.eligible}, {"9101", "9102"})
        self.assertEqual({match.entry_id for match in verbal_construction.eligible}, {"9201", "9202"})
        self.assertIsNone(hearsay.confirmed)
        self.assertIsNone(verbal_construction.confirmed)
        self.assertEqual(valid_modifier.confirmed.entry_id, "9301")
        self.assertEqual(valid_modifier.strategy, "source_context")

    def test_groups_deduplicate_exact_glosses_occurrences_and_examples(self):
        def homograph(surface, pos):
            return token(surface, "ようやく", "ようやく", (pos,))

        rows = [line(homograph("要約", "名詞"), homograph("ようやく", "副詞")),
                line(homograph("要略", "名詞")),
                line(homograph("要訳", "名詞")),
                line(homograph("要略", "名詞"), origin="other")]
        outputs = []
        for sentences in (rows, list(reversed(rows))):
            artifact = self.build(sentences)
            original = next(row for row in artifact.sentences if "要約ようやく" == row.text)
            original.lemma_occurrences["ようやく"].append(original.lemma_occurrences["ようやく"][0])
            stats = self.resolve(artifact)["ようやく"]
            result = stats.dictionary_resolution
            self.assertEqual((stats.frequency, result.confirmed, result.unresolved), (5, 5, 0))
            self.assertEqual([group.frequency for group in result.groups], [3, 1, 1])
            self.assertEqual(result.groups[0].entry_ids, {"50", "60"})
            self.assertEqual(result.groups[0].spellings, ("要略", "要約"))
            self.assertEqual(len(result.groups), 3)
            both = next(sentence for sentence in stats.sentences if sentence.text == "要約ようやく")
            self.assertEqual(len(both.meaning_spans), 2)
            self.assertEqual(len({s.text for s in stats.sentences}), len(stats.sentences))
            fields = word_to_anki_fields("ようやく", stats)
            outputs.append((fields["Meaning"], fields["Sentence"], fields["Frequency"]))
        self.assertEqual(outputs[0], outputs[1])

    def test_anki_existing_note_partial_and_complete(self):
        old = {"Expression": "うつる", "Meaning": "be photographed", "Sentence": "previous example",
               "Reading": "うつる", "Index": "0", "Frequency": "70", "Score": "0.0"}
        for partial in (True, False):
            with self.subTest(partial=partial):
                lines = [ARCHIVED_KANA, ARCHIVED_WRITTEN]
                if partial:
                    lines.append(UNMATCHED_KANA)
                data = self.resolve(self.build(self.archived(lines)))
                stats = data["うつる"]
                note = {"noteId": 501, "tags": ["fixture"], "fields": {
                    name: {"value": value} for name, value in old.items()
                }}
                calls, plans = [], []

                def invoke(action, params=None, *, calls=calls, note=note):
                    calls.append((action, params))
                    if action == "modelNames":
                        return ["Model"]
                    if action == "findNotes":
                        return [501]
                    if action == "notesInfo":
                        return [deepcopy(note)]
                    if action == "multi":
                        return [{"result": None, "error": None} for _ in params["actions"]]
                    self.fail(action)

                with patch("builtins.input", return_value="y"), patch("builtins.print"):
                    export_words_to_anki("Deck", {"うつる": stats}, "Model", invoke=invoke,
                                         details_handler=lambda plan, plans=plans: plans.append(deepcopy(plan)))
                planned = plans[0]["modify"][0]
                updates = [a["params"]["note"] for action, args in calls if action == "multi"
                           for a in args["actions"] if a["action"] == "updateNoteFields"]
                self.assertEqual(updates, [{"id": 501, "fields": {
                    name: change["after"] for name, change in planned["fields"].items()
                }}])
                meaning = updates[0]["fields"]["Meaning"]
                self.assertIn("move", meaning)
                self.assertEqual("be photographed" in meaning, partial)
                self.assertEqual("Sentence" in updates[0]["fields"], not partial)
                audit = plans[-1]["meaning_changes"][0]
                self.assertEqual(audit["previous_meaning"], "be photographed")
                self.assertEqual(audit["status"], "held" if partial else "applied")
                self.assertEqual(audit["coverage"], 0.5 if partial else 1.0)

    def test_anki_partial_addition_is_idempotent_against_legacy_meanings(self):
        stats = self.resolve(self.build(self.archived(
            [ARCHIVED_KANA, ARCHIVED_WRITTEN, UNMATCHED_KANA])))['うつる']
        fields = word_to_anki_fields('うつる', stats)
        previous = '1. move<br>2. be photographed'
        note = {'noteId': 12, 'fields': {'Meaning': {'value': previous}, 'Sentence': {'value': 'old example'}}}
        allowed, audit = protect_meaning_fields('うつる', note, fields, stats.dictionary_resolution)
        self.assertEqual(audit['status'], 'held')
        self.assertTrue(allowed['Meaning'].startswith(previous))
        self.assertEqual(allowed['Meaning'].count('move'), 1)
        self.assertIn('spread', allowed['Meaning'])
        note['fields']['Meaning']['value'] = allowed['Meaning']
        repeated, _audit = protect_meaning_fields('うつる', note, fields, stats.dictionary_resolution)
        self.assertEqual(repeated['Meaning'], allowed['Meaning'])

    def test_anki_new_cards_and_existing_duplicate_notes(self):
        partial = self.resolve(self.build(self.archived(
            [ARCHIVED_KANA, ARCHIVED_WRITTEN, UNMATCHED_KANA])))["うつる"]
        unresolved = self.resolve(self.build(self.archived([UNMATCHED_KANA])))["うつる"]
        for stats, counts in ((partial, 1), (unresolved, 0)):
            plans = []

            def invoke(action, params=None):
                if action == "modelNames":
                    return ["Model"]
                if action == "findNotes":
                    return []
                self.fail(action)

            with patch("builtins.print"):
                export_words_to_anki("Deck", {"うつる": stats}, "Model", invoke=invoke,
                                     output_only=True, details_handler=plans.append)
            self.assertEqual(len(plans[0]["add"]), counts)
            if counts:
                fields = plans[0]["add"][0]["fields"]
                self.assertNotIn("be photographed", fields["Meaning"])
                self.assertNotIn(UNMATCHED_KANA, fields["Sentence"])
                self.assertNotIn(ARCHIVED_WRITTEN, fields["Sentence"])

        plans = []

        def duplicates(action, params=None):
            if action == "modelNames":
                return ["Model"]
            if action == "findNotes":
                return [503, 502]
            if action == "notesInfo":
                return [{"noteId": number, "fields": {"Expression": {"value": "うつる"}}, "tags": []}
                        for number in [503, 502]]
            self.fail(action)

        with patch("builtins.print"):
            export_words_to_anki("Deck", {"うつる": partial}, "Model", invoke=duplicates,
                                 prune=True, output_only=True, details_handler=plans.append)
        plan = plans[0]
        self.assertEqual(plan["duplicate_expression_conflicts"], [{"expression": "うつる", "note_ids": [502, 503]}])
        self.assertEqual(plan["modify"], [])
        self.assertEqual(plan["delete"], [])
        json.dumps(partial.dictionary_resolution.diagnostics(partial.sentences), ensure_ascii=False)
