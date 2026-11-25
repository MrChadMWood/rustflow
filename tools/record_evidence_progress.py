#!/usr/bin/env python3
"""The LF-T040 progress recipe runs only at its recorded source cut."""
import argparse

from record_support import historical_exit


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--out', required=True)
    parser.parse_args()
    return historical_exit('LF-T040')


if __name__ == '__main__':
    raise SystemExit(main())
