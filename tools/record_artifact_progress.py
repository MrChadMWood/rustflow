#!/usr/bin/env python3
"""The LF-T007 progress recipe runs only at its recorded source cut."""
import argparse

from record_support import historical_exit


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--out', required=True)
    parser.add_argument('--scope', choices=('output-and-sizes', 'durability-errors', 'durability-cuts'),
                        default='output-and-sizes')
    parser.parse_args()
    return historical_exit('LF-T007')


if __name__ == '__main__':
    raise SystemExit(main())
