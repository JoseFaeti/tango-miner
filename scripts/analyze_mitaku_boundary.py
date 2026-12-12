"""Count comparative みたく and 見る + たい boundaries from a run manifest."""

import argparse
import json
import sys
from collections import Counter
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.grammar_rules.alignment import aligned_tokens
from src.steps.ExtractSentencesStep.index import normalize_sentence_boundaries
from src.steps.MergeTokensStep.index import combine_tokens_jmdict, get_jmdict
from src.steps.NormalizeSentences.index import (
    has_at_least_n_hiragana,
    normalize_sentence,
)
from src.steps.TokenizeStep.index import (
    TOKENIZER_MODE,
    get_tokenizer,
    sudachi_node_to_dict,
)


def _occurrences(text):
    for spelling in ("みたく", "見たく"):
        start = 0
        while (start := text.find(spelling, start)) >= 0:
            yield start, start + len(spelling), spelling
            start += len(spelling)


def _desiderative_pair(tokens):
    if len(tokens) != 2:
        return False
    miru, tai = tokens
    miru_pos, tai_pos = miru["pos"], tai["pos"]
    return (
        miru["lemma"] in {"みる", "見る"}
        and len(miru_pos) >= 6 and miru_pos[0] == "動詞"
        and miru_pos[5].startswith("連用形")
        and tai["surface"] == "たく" and tai["lemma"] == "たい"
        and len(tai_pos) >= 6 and tai_pos[0] == "助動詞"
        and tai_pos[5].startswith("連用形")
    )


def _classify(text, tokens, spans):
    counts = Counter()
    ambiguous_patterns = Counter()
    for start, end, spelling in _occurrences(text):
        overlapping = [
            (token, span) for token, span in zip(tokens, spans)
            if span[0] < end and start < span[1]
        ]
        covered = [token for token, _ in overlapping]
        covered_spans = [span for _, span in overlapping]
        if (len(covered) == 1 and covered_spans == [(start, end)]
                and spelling == "みたく"
                and covered[0]["surface"] == covered[0]["lemma"] == "みたく"
                and tuple(covered[0]["pos"][:2]) == ("形状詞", "助動詞語幹")):
            counts["retained_comparatives"] += 1
        elif (len(covered) == 2 and covered_spans[0][0] == start
              and covered_spans[-1][1] == end and _desiderative_pair(covered)):
            counts["desiderative_pairs"] += 1
            if spelling == "見たく":
                counts["kanji_controls"] += 1
        elif (
            spelling == "みたく" and len(covered) == 2
            and covered_spans[0][0] < start < covered_spans[0][1]
            and covered[0].get("lemma") not in {"みる", "見る"}
            and covered[0].get("pos", [None])[0] == "動詞"
            and covered[0].get("pos", [None] * 6)[5].startswith("連用形")
            and covered[0].get("surface", "").endswith("み")
            and covered[1].get("surface") == "たく"
            and covered[1].get("lemma") == "たい"
            and covered[1].get("pos", [None])[0] == "助動詞"
        ):
            counts["other_verb_tai_substrings"] += 1
        elif (
            spelling == "見たく"
            and [token.get("surface") for token in covered] == ["見", "た", "くせ"]
            and [token.get("lemma") for token in covered] == ["見る", "た", "くせ"]
        ):
            counts["kanji_past_kuse_substrings"] += 1
        else:
            counts["ambiguous"] += 1
            pattern = tuple(
                (token.get("surface"), token.get("lemma"),
                 tuple(token.get("pos", ())[:2]))
                for token in covered
            )
            if pattern:
                ambiguous_patterns[json.dumps((spelling, pattern), ensure_ascii=True)] += 1
    return counts, ambiguous_patterns


def _false_merge_count(tokens):
    return sum(
        token.get("analysis_rule") == "jmdict_surface_merge"
        and token.get("lemma") == "みたく"
        and [getattr(part, "surface", None)
             for part in token.get("components", ())] == ["み", "たく"]
        for token in tokens
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input_manifest", type=Path,
                        help="input-manifest.json from a completed run")
    args = parser.parse_args()
    manifest = json.loads(args.input_manifest.read_text(encoding="utf-8"))
    paths = [Path(row["path"]) for row in manifest]
    if any(not path.is_file() for path in paths):
        raise SystemExit("The manifest references an input file that is unavailable.")

    tokenizer = get_tokenizer()
    dictionary = get_jmdict()
    counts = Counter(source_files=len(paths))
    baseline_merges = 0
    fixed_merges = 0
    ambiguous_patterns = Counter()

    for path in paths:
        source_text = path.read_text(encoding="utf-8")
        sentences, _ = normalize_sentence_boundaries(source_text)
        for sentence in sentences:
            text = normalize_sentence(sentence)
            if (len(text) < 5 or not has_at_least_n_hiragana(text, 2)
                    or not ("みたく" in text or "見たく" in text)):
                continue
            counts["candidate_sentences"] += 1
            raw_tokens = [
                sudachi_node_to_dict(node)
                for node in tokenizer.tokenize(text, TOKENIZER_MODE)
            ]
            aligned, error = aligned_tokens(text, raw_tokens)
            if error:
                counts["alignment_errors"] += 1
                continue
            spans = [tuple(token["span"]) for token in aligned]
            sentence_counts, sentence_patterns = _classify(text, aligned, spans)
            counts.update(sentence_counts)
            ambiguous_patterns.update(sentence_patterns)

            with patch(
                "src.steps.MergeTokensStep.grammar_guards._is_miru_desiderative",
                return_value=False,
            ):
                baseline = combine_tokens_jmdict(raw_tokens, dictionary)
            baseline_merges += _false_merge_count(baseline)
            fixed = combine_tokens_jmdict(raw_tokens, dictionary)
            fixed_merges += _false_merge_count(fixed)

    report = {
        "source_files": counts["source_files"],
        "candidate_sentences": counts["candidate_sentences"],
        "surface_occurrences": sum(counts[key] for key in (
            "retained_comparatives", "desiderative_pairs",
            "other_verb_tai_substrings", "kanji_past_kuse_substrings",
            "ambiguous"
        )),
        "baseline_false_candidate_merges": baseline_merges,
        "removed_false_candidate_merges": baseline_merges - fixed_merges,
        "retained_single_token_comparatives": counts["retained_comparatives"],
        "kanji_desiderative_controls": counts["kanji_controls"],
        "kanji_past_kuse_substrings": counts["kanji_past_kuse_substrings"],
        "other_verb_tai_substrings": counts["other_verb_tai_substrings"],
        "ambiguous_occurrences": counts["ambiguous"],
        "post_fix_false_merges": fixed_merges,
        "alignment_errors": counts["alignment_errors"],
        "ambiguous_token_patterns": ambiguous_patterns.most_common(10),
    }
    print(json.dumps(report, ensure_ascii=True, indent=2))


if __name__ == "__main__":
    main()
