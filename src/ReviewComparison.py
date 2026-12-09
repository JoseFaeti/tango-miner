# ruff: noqa: N999 -- Preserve established public module names.
"""Build compact, reproducible samples from a complete run comparison."""
import hashlib
import html
import math
import re


def _minimal_score_only(item, threshold):
    fields = item['fields']
    if set(fields) != {'score'}:
        return False
    try:
        before, after = (float(fields['score'][key]) for key in ('before', 'after'))
        return math.isfinite(before) and math.isfinite(after) and abs(after - before) <= threshold
    except (KeyError, TypeError, ValueError, OverflowError):
        return False


def _rank(item):
    return hashlib.sha256(item['candidate'].encode('utf-8')).hexdigest()


def _examples(value):
    parts = re.split(r'<br\s*/?>\s*<br\s*/?>', value or '', flags=re.IGNORECASE)
    return [html.unescape(re.sub(r'<[^>]*>', '', re.sub(r'<br\s*/?>', '\n', part, flags=re.IGNORECASE))).strip()
            for part in parts if part.strip()]


def _example_context(value):
    return [text[:500] + ('…' if len(text) > 500 else '') for text in _examples(value)[:2]]


def _example_kind(values):
    before, after = (_examples(values.get(key, '')) for key in ('before', 'after'))
    # Sentence tags contain scores; compare text separately to detect score-only changes.
    sentences = lambda rows: [row.split('\n')[0] for row in rows]
    old, new = sentences(before), sentences(after)
    if sorted(old) == sorted(new):
        return 'reordered' if old != new else 'scores_or_metadata'
    return 'sentences_changed'


def _list(value):
    return value if isinstance(value, list) else [value]


def _pair(value):
    if isinstance(value, list):
        if len(value) != 2:
            raise ValueError('Expected two values for a changed field')
        return {'before': value[0], 'after': value[1]}
    return {'before': value, 'after': value}


def _normalize_v3(report):
    changes = report['changes']
    def rows(category):
        return _list(changes[category]) if changes[category] else []
    changed = []
    for item in rows('changed'):
        fields = {}
        for name, value in item['fields'].items():
            if name != 'examples':
                fields[name] = _pair(value)
                continue
            sides = {'before': [], 'after': []}
            for example in _list(value):
                texts = _pair(example['text'])
                scores = _pair(example.get('score'))
                for side, values in sides.items():
                    if texts[side] is not None:
                        suffix = f"<br>{scores[side]}" if scores[side] is not None else ''
                        values.append(f"{texts[side]}{suffix}")
            fields[name] = {side: '<br><br>'.join(parts) for side, parts in sides.items()}
        changed.append({**item, 'fields': fields})
    return {**report, 'changes': {**changes, 'changed': changed,
                                  'added': rows('added'), 'removed': rows('removed')}}


def _sample(items, field):
    ordered = sorted(items, key=_rank)
    selected = []
    def add(item):
        if item not in selected:
            selected.append(item)
    if field in ('frequency', 'score', 'index'):
        numeric = []
        for item in items:
            values = item['values']
            try:
                before, after = float(values['before']), float(values['after'])
                numeric.append((after - before, item))
            except (KeyError, TypeError, ValueError):
                continue
        for direction in (-1, 1):
            group = sorted((x for x in numeric if x[0] * direction > 0),
                           key=lambda x: (-abs(x[0]), x[1]['candidate']))
            if group:
                add(group[0][1])
                add(group[len(group) // 2][1])
    for item in ordered:
        if len(selected) >= 5:
            break
        add(item)
    return selected[:5]


def summarize_review_comparison(report, threshold=20):
    if report.get('schema_version') in (3, 4):
        report = _normalize_v3(report)
    if isinstance(threshold, bool) or not isinstance(threshold, (int, float)) or not math.isfinite(threshold) or threshold < 0:
        raise ValueError('threshold must be a finite non-negative number')
    changes = report['changes']
    retained = [item for item in changes['changed'] if not _minimal_score_only(item, threshold)]
    fields, groups = {}, {}
    for item in retained:
        for field, values in item['fields'].items():
            fields[field] = fields.get(field, 0) + 1
            category = _example_kind(values) if field == 'examples' else field
            sample = {'candidate': item['candidate'], 'values': values}
            if field == 'examples':
                sample['values'] = {key: _example_context(values.get(key, '')) for key in ('before', 'after')}
                sample['examples_limited'] = True
            if field == 'frequency' and 'examples' in item['fields']:
                sample['example_context'] = {
                    key: _example_context(item['fields']['examples'].get(key, ''))
                    for key in ('before', 'after')}
            groups.setdefault(category, []).append(sample)
    samples = {}
    for category, items in groups.items():
        samples[category] = {'count': len(items), 'items': _sample(items, category)}
    return {
        **{key: report.get(key) for key in ('status', 'baseline', 'current', 'inputs_identical', 'config_identical')},
        'counts': report['counts'], 'field_counts': fields,
        'minimal_changes': {'score_change_threshold': threshold,
                            'excluded_score_only_entries': len(changes['changed']) - len(retained),
                            'included_changed_entries': len(retained),
                            'note': 'Score-only changes at or below the absolute threshold are excluded; original counts remain unfiltered.'},
        'sampling': 'Up to five per category; numeric extremes and midpoints by direction, then stable SHA-256 candidate order.',
        'samples': samples,
        'added': [x['candidate'] for x in changes['added'][:20]],
        'removed': [x['candidate'] for x in changes['removed'][:20]],
        'added_omitted': max(0, len(changes['added']) - 20),
        'removed_omitted': max(0, len(changes['removed']) - 20),
        'frequency_trace': 'Occurrence-level reservation history unavailable in run comparison; frequency causes cannot be verified from aggregate counts.',
    }
