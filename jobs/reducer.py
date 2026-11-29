#!/usr/bin/env python3
"""Hadoop Streaming Reducer: menjumlahkan jumlah transaksi per kategori."""

import sys


def reduce_stream(stdin, stdout, stderr):
    current_key = None
    current_count = 0
    malformed_lines = 0

    for raw_line in stdin:
        line = raw_line.rstrip("\r\n")
        if not line:
            continue

        if "\t" not in line:
            malformed_lines += 1
            continue

        key, count_str = line.split("\t", 1)
        key = key.strip()
        if not key:
            malformed_lines += 1
            continue

        try:
            count = int(count_str.strip())
        except ValueError:
            malformed_lines += 1
            continue

        if current_key == key:
            current_count += count
        else:
            if current_key is not None:
                stdout.write(f"{current_key}\t{current_count}\n")
            current_key = key
            current_count = count

    if current_key is not None:
        stdout.write(f"{current_key}\t{current_count}\n")

    if malformed_lines:
        stderr.write(f"[reducer] skipped_malformed={malformed_lines}\n")


def main():
    reduce_stream(sys.stdin, sys.stdout, sys.stderr)


if __name__ == "__main__":
    main()
