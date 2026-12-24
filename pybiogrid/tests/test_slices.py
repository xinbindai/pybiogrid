from __future__ import annotations

import io
import os

import pytest

from pybiogrid.slices import SliceManager, build_slices, read_group_id
from pybiogrid.status import Status


def make_slice_files(workdir, sizes):
    paths = []
    for index, size in enumerate(sizes):
        path = os.path.join(workdir, f"slice_{index}.slice")
        with open(path, "w", encoding="utf-8") as handle:
            handle.write("x" * size)
        paths.append(path)
    return paths


def test_build_slices_records_size_and_paths(workdir):
    paths = make_slice_files(workdir, [10, 20, 5])
    slices = build_slices(paths)
    assert [s.size for s in slices] == [10, 20, 5]
    assert [s.id for s in slices] == [0, 1, 2]
    assert slices[0].output_path.endswith(".slice.out")
    assert slices[0].error_path.endswith(".slice.err")


def test_dispatch_order_biggest_first(workdir):
    manager = SliceManager(build_slices(make_slice_files(workdir, [10, 30, 20])))
    assert [manager.take_ready().id for _ in range(3)] == [1, 2, 0]
    assert manager.take_ready() is None


def test_dispatch_order_by_id(workdir):
    manager = SliceManager(
        build_slices(make_slice_files(workdir, [10, 30, 20])), order="id"
    )
    assert [manager.take_ready().id for _ in range(3)] == [0, 1, 2]


def test_take_ready_marks_running_and_release_updates_stats(workdir):
    manager = SliceManager(build_slices(make_slice_files(workdir, [1, 1])))
    first = manager.take_ready()
    assert first.status is Status.RUNNING
    assert manager.has_running() and manager.has_ready()

    manager.release(first, Status.FINISHED, runtime=4.0)
    assert manager.finished_count == 1
    assert manager.average_runtime == 4.0
    assert manager.progress == 0.5

    second = manager.take_ready()
    manager.release(second, Status.FINISHED, runtime=2.0)
    assert manager.average_runtime == 3.0
    assert manager.progress == 1.0
    assert not manager.has_ready() and not manager.has_running()


def test_requeued_slice_is_handed_out_again(workdir):
    manager = SliceManager(build_slices(make_slice_files(workdir, [1])))
    slice_ = manager.take_ready()
    manager.release(slice_, Status.READY)
    assert manager.take_ready() is slice_
    assert manager.finished_count == 0


def test_group_mode_filters_by_modulus(workdir):
    paths = make_slice_files(workdir, [1, 1, 1, 1])
    for index, path in enumerate(paths):
        with open(path, "w", encoding="utf-8") as handle:
            handle.write(f"#groupID={index}\ndata\n")
    slices = build_slices(paths, group_mode=True)
    assert [s.group_id for s in slices] == [0, 1, 2, 3]

    manager = SliceManager(slices, order="id", group_mode=True)
    # Node 1 of a 2-node cluster only takes the odd-numbered groups.
    assert manager.take_ready(group_id=1, group_modulus=2).id == 1
    assert manager.take_ready(group_id=1, group_modulus=2).id == 3
    assert manager.take_ready(group_id=1, group_modulus=2) is None


def test_read_group_id(tmp_path):
    path = tmp_path / "s.slice"
    path.write_text(">groupID=42\nACGT\n", encoding="utf-8")
    assert read_group_id(str(path)) == 42
    path.write_text("no marker\n", encoding="utf-8")
    assert read_group_id(str(path)) is None


def test_merge_orders_by_id_and_skips_failed_output(workdir):
    paths = make_slice_files(workdir, [1, 1, 1])
    slices = build_slices(paths)
    manager = SliceManager(slices, order="size-desc")
    for index, slice_ in enumerate(slices):
        with open(slice_.output_path, "w", encoding="utf-8") as handle:
            handle.write(f"out{index}\n")
        with open(slice_.error_path, "w", encoding="utf-8") as handle:
            handle.write(f"err{index}\n")
    slices[0].status = Status.FINISHED
    slices[1].status = Status.FAILED
    slices[2].status = Status.FINISHED

    out, err = io.BytesIO(), io.BytesIO()
    skipped = manager.merge(out, err)

    assert out.getvalue() == b"out0\nout2\n"
    # stderr of the failed slice is kept -- that is where the diagnosis lives.
    assert err.getvalue() == b"err0\nerr1\nerr2\n"
    assert [s.id for s in skipped] == [1]


def test_merge_to_files_writes_both(workdir, tmp_path):
    slices = build_slices(make_slice_files(workdir, [1]))
    slices[0].status = Status.FINISHED
    open(slices[0].output_path, "w").write("hello\n")
    open(slices[0].error_path, "w").write("warn\n")
    manager = SliceManager(slices)

    out_path = str(tmp_path / "merged.out")
    err_path = str(tmp_path / "merged.err")
    manager.merge_to_files(out_path, err_path, separator=b"--\n")
    assert open(out_path).read() == "--\nhello\n"
    assert open(err_path).read() == "--\nwarn\n"


def test_empty_manager_rejected():
    with pytest.raises(ValueError):
        SliceManager([])
