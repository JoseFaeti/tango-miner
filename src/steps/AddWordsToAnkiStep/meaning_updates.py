"""Plan meaning changes without dropping evidence from an existing note."""

import re
from dataclasses import replace
from html import unescape
from unicodedata import normalize

_GROUP = re.compile(r'<div data-tango-meaning="([0-9a-f]{64})">.*?</div>', re.DOTALL)
_BREAK = re.compile(r"<br\s*/?>", re.IGNORECASE)
_TAG = re.compile(r"<[a-zA-Z/!]")


def _gloss_line(text):
    return normalize("NFC", " ".join(unescape(re.sub(r"^\d+\.\s*", "", text.strip())).split()))


def _previous_content(meaning):
    groups = {match[1] for match in _GROUP.finditer(meaning)}
    remainder = _GROUP.sub("", meaning)
    unclassified = bool(_TAG.search(_BREAK.sub("", remainder)))
    glosses = {_gloss_line(line) for line in _BREAK.split(remainder) if line.strip()}
    return groups, glosses, unclassified


def protect_meaning_fields(word, note, fields, resolution):
    """Return the allowed fields and an audit row for a potential meaning loss."""
    previous = note["fields"]["Meaning"]["value"]
    proposed = fields["Meaning"]
    if resolution is None and not _GROUP.search(previous):
        return fields, None
    previous_sentence = note['fields']['Sentence']['value']
    if previous == proposed:
        if resolution is not None and not resolution.complete and previous_sentence:
            return {**fields, 'Sentence': previous_sentence}, None
        return fields, None

    existing_groups, existing_glosses, unclassified = _previous_content(previous)
    if resolution and existing_glosses - {_gloss_line(gloss) for gloss in resolution.known_glosses}:
        unclassified = True
    new_groups = resolution.groups if resolution else ()
    new_glosses = {_gloss_line("; ".join(sense.glosses)) for group in new_groups for sense in group.senses}
    removed = (existing_groups - {group.identity for group in new_groups}
               or existing_glosses - new_glosses or unclassified)
    complete = resolution is not None and resolution.complete
    allowed = dict(fields)
    if previous and (not complete or unclassified):
        if removed:
            additions = []
            present = set(existing_groups)
            for group in new_groups:
                if group.identity in present:
                    continue
                senses = tuple(sense for sense in group.senses
                               if _gloss_line('; '.join(sense.glosses)) not in existing_glosses)
                if senses:
                    addition = replace(group, senses=senses)
                    if addition.identity not in present:
                        additions.append(addition)
                        present.add(addition.identity)
            start = len(existing_groups) + bool(existing_glosses)
            allowed['Meaning'] = previous + ''.join(
                group.to_html(number) for number, group in enumerate(additions, start + 1))
        # The old examples can refer to any of the meanings just retained.
        allowed["Sentence"] = previous_sentence

    if not removed:
        return allowed, None
    total = resolution.total if resolution else None
    confirmed = resolution.confirmed if resolution else None
    held = not complete or unclassified
    reason = ("unclassified_existing_content" if unclassified else "incomplete_occurrence_resolution"
              if held else "unsupported_by_current_corpus")
    return allowed, {
        "expression": word, "note_id": note["noteId"], "previous_meaning": previous,
        "proposed_meaning": proposed, "allowed_meaning": allowed["Meaning"],
        "total": total, "confirmed": confirmed, "coverage": confirmed / total if total else None,
        "conflicting": resolution.conflicting if resolution else None,
        "status": "held" if held else "planned", "reason": reason,
    }
