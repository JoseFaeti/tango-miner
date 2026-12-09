"""Summarize an archive comparison as JSON on standard output."""
import argparse
import json
import sys
from pathlib import Path

from src.ReviewComparison import summarize_review_comparison


def main():
    sys.stdout.reconfigure(encoding='utf-8')
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('comparison', type=Path)
    parser.add_argument('--threshold', type=float, default=20)
    args = parser.parse_args()
    try:
        report = json.loads(args.comparison.read_text(encoding='utf-8'))
        print(json.dumps(summarize_review_comparison(report, args.threshold), ensure_ascii=False, indent=2))
    except (OSError, ValueError, TypeError, KeyError, AttributeError) as exc:
        print(f'Error: could not summarize CSV changes: {exc}', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
