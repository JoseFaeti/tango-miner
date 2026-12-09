"""Compare two completed archives and write the full JSON comparison."""
import argparse
import json
import sys
from pathlib import Path

from src.RunComparison import build_change_report, load_run


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('baseline', type=Path)
    parser.add_argument('current', type=Path)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    try:
        report = build_change_report(load_run(args.baseline), load_run(args.current))
        args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    except (OSError, ValueError, TypeError, KeyError) as exc:
        print(f'Comparison failed: {exc}', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
