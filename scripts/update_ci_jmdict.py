"""Add complete JMdict entries for selected forms to the CI dictionary fixture."""
import argparse
import hashlib
import xml.etree.ElementTree as ET
from pathlib import Path

from check_jmdict import TESTED_SHA256

FIXTURE = Path('tests/fixtures/jmdict-ci.xml')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('dictionary', type=Path, help='Path to the tested JMdict_e XML')
    parser.add_argument('forms', nargs='+', help='Forms whose complete matching entries should be included')
    parser.add_argument('--output', type=Path, default=FIXTURE)
    args = parser.parse_args()

    with args.dictionary.open("rb") as source:
        digest = hashlib.file_digest(source, "sha256").hexdigest()
    if digest != TESTED_SHA256:
        parser.error(f"Dictionary does not match the tested baseline: {digest}")

    existing = ET.parse(FIXTURE).getroot()
    entry_ids = {entry.findtext('ent_seq') for entry in existing.findall('entry')}
    requested = set(args.forms)
    found = set()
    result = ET.Element('JMdict')
    for entry in ET.parse(args.dictionary).getroot().findall('entry'):
        forms = {element.text for element in entry.findall('./k_ele/keb') + entry.findall('./r_ele/reb')}
        matches = forms & requested
        found.update(matches)
        if entry.findtext('ent_seq') in entry_ids or matches:
            result.append(entry)
    if found != requested:
        parser.error('Forms not found: ' + ', '.join(sorted(requested - found)))
    missing_ids = entry_ids - {entry.findtext('ent_seq') for entry in result}
    if missing_ids:
        parser.error('Source dictionary does not contain all existing fixture entries')
    ET.indent(result, space='  ')
    ET.ElementTree(result).write(args.output, encoding='utf-8', xml_declaration=True)
    print(f'Wrote {len(result)} entries to {args.output}')


if __name__ == '__main__':
    main()
