#!/usr/bin/env bash
# Toy per-slice worker: prints "<hostname> <multiplier*value>" for each line.
#
#   pybiogrid --split-by line "examples/analyze.sh /tmp/input.txt 10"
#
# $1 is the slice file (biogrid substitutes it), $2 is a plain argument.
set -euo pipefail
slice_file="$1"
multiplier="${2:-1}"
while read -r value; do
    [ -z "$value" ] && continue
    echo "$(hostname) $((value * multiplier))"
done < "$slice_file"
