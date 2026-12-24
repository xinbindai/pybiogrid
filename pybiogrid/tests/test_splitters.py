from __future__ import annotations

import json

import pytest

from pybiogrid.splitters import (
    SplitError,
    compute_slice_size,
    get_splitter,
    make_slice_path,
)


def test_line_splitter_skips_blank_lines(numbers_file):
    splitter = get_splitter("line")
    assert splitter.count(numbers_file) == 100


def test_line_splitter_writes_expected_slices(numbers_file, workdir):
    splitter = get_splitter("line")
    paths = splitter.split(numbers_file, workdir, "slice_", slice_size=10)
    assert len(paths) == 10
    assert paths[0] == make_slice_path(workdir, "slice_", 0, ".txt")

    seen = []
    for path in paths:
        lines = open(path, encoding="utf-8").read().splitlines()
        assert len(lines) == 10
        seen.extend(lines)
    # Every element appears exactly once, in order, blanks removed.
    assert seen == [str(i) for i in range(1, 101)]


def test_last_short_slice_is_merged_to_satisfy_min_size(numbers_file, workdir):
    # 100 lines / 30 = 3 full slices + a 10-line tail; min 20 folds the tail back.
    paths = get_splitter("line").split(
        numbers_file, workdir, "slice_", slice_size=30, min_slice_size=20
    )
    assert len(paths) == 3
    tail = open(paths[-1], encoding="utf-8").read().splitlines()
    assert len(tail) == 40


def test_json_splitter_uses_json_path_and_emits_arrays(json_file, workdir):
    splitter = get_splitter("json", json_path="data.records")
    assert splitter.count(json_file) == 40

    paths = splitter.split(json_file, workdir, "slice_", slice_size=15)
    assert len(paths) == 3
    total = []
    for path in paths:
        assert path.endswith(".json")
        chunk = json.load(open(path, encoding="utf-8"))
        assert isinstance(chunk, list)
        total.extend(chunk)
    assert len(total) == 40
    assert total[0] == {"id": 1, "value": 2}
    assert total[-1] == {"id": 40, "value": 80}


def test_json_splitter_accepts_root_array(tmp_path, workdir):
    path = tmp_path / "root.json"
    path.write_text(json.dumps([{"n": i} for i in range(9)]), encoding="utf-8")
    paths = get_splitter("json").split(str(path), workdir, "s_", slice_size=4)
    assert [len(json.load(open(p))) for p in paths] == [4, 4, 1]


def test_json_splitter_rejects_bad_path(json_file, workdir):
    with pytest.raises(SplitError, match="does not resolve"):
        get_splitter("json", json_path="data.missing").count(json_file)


def test_json_splitter_rejects_non_array(json_file, workdir):
    with pytest.raises(SplitError, match="Expected a JSON array"):
        get_splitter("json", json_path="meta").count(json_file)


def test_fasta_splitter_groups_records(tmp_path, workdir):
    path = tmp_path / "seqs.fasta"
    path.write_text(
        ">a\nAAAA\nAAAA\n>b\nCCCC\n>c\nGGGG\n>d\nTTTT\n", encoding="utf-8"
    )
    splitter = get_splitter("fasta")
    assert splitter.count(str(path)) == 4
    paths = splitter.split(str(path), workdir, "s_", slice_size=2)
    assert len(paths) == 2
    first = open(paths[0], encoding="utf-8").read()
    assert first.startswith(">a\nAAAA\nAAAA\n>b")


def test_empty_input_raises(tmp_path, workdir):
    path = tmp_path / "empty.txt"
    path.write_text("\n\n   \n", encoding="utf-8")
    with pytest.raises(SplitError):
        get_splitter("line").split(str(path), workdir, "s_", slice_size=5)


def test_unknown_splitter():
    with pytest.raises(SplitError, match="Unknown splitter"):
        get_splitter("parquet")


@pytest.mark.parametrize(
    "elements,slots,factor,minimum,expected",
    [
        (1000, 10, 20, 1, 5),      # 200 slices of 5
        (100, 8, 20, 1, 1),        # more capacity than work -> smallest slices
        (1000, 10, 20, 4, 4),      # rounded down to a multiple of the minimum
        (1000, 1, 1, 1, 1000),     # one slot, one slice
        (7, 4, 20, 1, 1),
    ],
)
def test_compute_slice_size(elements, slots, factor, minimum, expected):
    assert compute_slice_size(elements, slots, factor, minimum) == expected


def test_slice_size_never_zero():
    assert compute_slice_size(0, 100, 100, 1) >= 1
