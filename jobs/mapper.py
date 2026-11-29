#!/usr/bin/env python3
"""Hadoop Streaming Mapper: mengekstrak kolom category (indeks 23) per transaksi."""

import csv
import sys

EXPECTED_COLUMNS = 62
CATEGORY_INDEX = 23
HEADER_FIRST_COL = "order_id"


def process_stream(stdin, stdout, stderr):
    malformed_count = 0
    blank_category_count = 0
    emitted_count = 0

    reader = csv.reader(stdin)
    for row in reader:
        if not row:
            continue

        # Lewati baris header jika split input memuat header
        if row[0].strip() == HEADER_FIRST_COL or (
            len(row) > CATEGORY_INDEX and row[CATEGORY_INDEX].strip().lower() == "category"
        ):
            continue

        if len(row) != EXPECTED_COLUMNS:
            malformed_count += 1
            continue

        category = row[CATEGORY_INDEX].strip()
        if not category:
            blank_category_count += 1
            continue

        stdout.write(f"{category}\t1\n")
        emitted_count += 1

    if malformed_count or blank_category_count:
        stderr.write(
            f"[mapper] emitted={emitted_count} malformed={malformed_count} blank_category={blank_category_count}\n"
        )


def main():
    process_stream(sys.stdin, sys.stdout, sys.stderr)


if __name__ == "__main__":
    main()
