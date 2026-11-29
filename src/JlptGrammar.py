# ruff: noqa: N999 -- Preserve established public module names.
"""Identify reference points supported by recorded grammar occurrences."""
from src.grammar_rules.alignment import aligned_tokens


def detected_points(rules, occurrences, spans, sentences):
    points = set()
    conditional = {}
    for rule in rules:
        if not occurrences[rule.id].count:
            continue
        for binding in rule.jlpt_points:
            if len(binding) > 1:
                conditional.setdefault(rule.id, []).append(binding)
            else:
                points.add(binding['point'])
    for index, matches in spans.items():
        relevant = [(rule_id, start, end) for rule_id, start, end in matches if rule_id in conditional]
        if not relevant:
            continue
        sentence = sentences[index]
        tokens, error = aligned_tokens(sentence.text, sentence.tokens)
        if error:
            continue
        for rule_id, start, end in relevant:
            lemmas = {token['lemma'] for token in tokens if start <= token['span'][0] and token['span'][1] <= end}
            previous = {token['surface'] for token in tokens if token['span'][1] == start}
            surface = sentence.text[start:end]
            for binding in conditional[rule_id]:
                if (('lemma' not in binding or binding['lemma'] in lemmas)
                        and ('previous_surface' not in binding or binding['previous_surface'] in previous)
                        and ('surface_prefix' not in binding or surface.startswith(binding['surface_prefix']))):
                    points.add(binding['point'])
    return sorted(points)
