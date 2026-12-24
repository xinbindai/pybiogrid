"""Input splitters.

A splitter turns one big input file into ``N`` slice files inside the working
directory.  Splitters are registered by name so new input formats can be added
without touching the scheduler.

Built-in splitters
------------------

``line``
    Plain text.  One *element* is one non-blank line.
``json``
    A JSON document containing an array.  One *element* is one array item.
    ``--json-path`` selects a nested array (dotted path, e.g. ``data.records``).
``fasta``
    Backwards compatibility with the Java implementation: one *element* is one
    FASTA record (a ``>``/``#`` header plus the sequence lines under it).

Every splitter implements :meth:`Splitter.count` (how many elements the input
has, used to compute the slice size) and :meth:`Splitter.split` (write the
slice files and return their paths).
"""

from __future__ import annotations

import abc
import json
import os
from typing import Callable, Iterable, Iterator, List

SLICE_SUFFIX = ".slice"


class SplitError(Exception):
    """Raised when the input cannot be split (missing/empty/malformed file)."""


class Splitter(abc.ABC):
    """Base class for input splitters."""

    #: Name used by ``--split-by`` and by :func:`get_splitter`.
    name: str = ""
    #: Extension appended to each slice file (after the slice suffix).
    slice_extension: str = ""

    def __init__(self, **options: object) -> None:
        self.options = options

    # -- interface ---------------------------------------------------------
    @abc.abstractmethod
    def elements(self, path: str) -> Iterator[str]:
        """Yield the input's elements, already serialized as text."""

    def count(self, path: str) -> int:
        """Number of splittable elements in ``path``."""
        return sum(1 for _ in self.elements(path))

    def render(self, chunk: List[str]) -> str:
        """Serialize one group of elements into the body of a slice file."""
        return "".join(chunk)

    # -- driver ------------------------------------------------------------
    def split(
        self,
        path: str,
        workdir: str,
        prefix: str,
        slice_size: int,
        min_slice_size: int = 1,
    ) -> List[str]:
        """Write slice files and return their paths in order.

        The last slice is merged into the previous one when it would otherwise
        be smaller than ``min_slice_size`` -- same guarantee the Java version
        makes, so a downstream tool that needs e.g. paired lines never sees a
        short tail.
        """
        if slice_size < 1:
            raise ValueError("slice_size must be >= 1")
        os.makedirs(workdir, exist_ok=True)

        groups: List[List[str]] = []
        current: List[str] = []
        for element in self.elements(path):
            current.append(element)
            if len(current) == slice_size:
                groups.append(current)
                current = []
        if current:
            groups.append(current)

        if not groups:
            raise SplitError(
                f"No elements found in {path!r}; nothing to compute. "
                f"(splitter={self.name})"
            )

        if len(groups) > 1 and len(groups[-1]) < min_slice_size:
            groups[-2].extend(groups.pop())

        paths: List[str] = []
        for index, group in enumerate(groups):
            slice_path = make_slice_path(workdir, prefix, index, self.slice_extension)
            with open(slice_path, "w", encoding="utf-8") as handle:
                handle.write(self.render(group))
            paths.append(slice_path)
        return paths


def make_slice_path(workdir: str, prefix: str, index: int, extension: str = "") -> str:
    """Build the canonical path of slice ``index``."""
    return os.path.join(workdir, f"{prefix}{index}{SLICE_SUFFIX}{extension}")


def open_text(path: str):
    """Open an input file, turning OS errors into :class:`SplitError`."""
    try:
        return open(path, "r", encoding="utf-8", errors="replace")
    except FileNotFoundError:
        raise SplitError(f"Failed to find input file {path!r}") from None
    except OSError as exc:
        raise SplitError(f"Cannot read input file {path!r}: {exc}") from None


class LineSplitter(Splitter):
    """Split a text file by line, skipping blank/whitespace-only lines."""

    name = "line"
    slice_extension = ".txt"

    def elements(self, path: str) -> Iterator[str]:
        with open_text(path) as handle:
            for raw in handle:
                if not raw.strip():
                    continue
                yield raw if raw.endswith("\n") else raw + "\n"


class JsonSplitter(Splitter):
    """Split a JSON array; each slice file is itself a valid JSON array.

    ``json_path`` (dotted) selects a nested array, so both of these work::

        [ {...}, {...} ]
        { "meta": {...}, "data": { "records": [ {...}, {...} ] } }

    ``json_indent`` controls the formatting of the emitted slice files.
    """

    name = "json"
    slice_extension = ".json"

    def __init__(self, json_path: str = "", json_indent: int | None = None, **options: object) -> None:
        super().__init__(**options)
        self.json_path = json_path
        self.json_indent = json_indent

    def _load_array(self, path: str) -> List[object]:
        try:
            with open_text(path) as handle:
                document = json.load(handle)
        except json.JSONDecodeError as exc:
            raise SplitError(f"{path!r} is not valid JSON: {exc}") from exc

        node = document
        if self.json_path:
            for key in self.json_path.split("."):
                if not isinstance(node, dict) or key not in node:
                    raise SplitError(
                        f"json-path {self.json_path!r} does not resolve in {path!r} "
                        f"(stopped at {key!r})"
                    )
                node = node[key]
        if not isinstance(node, list):
            where = self.json_path or "<root>"
            raise SplitError(
                f"Expected a JSON array at {where} in {path!r}, got {type(node).__name__}"
            )
        return node

    def elements(self, path: str) -> Iterator[str]:
        for item in self._load_array(path):
            yield json.dumps(item, ensure_ascii=False)

    def render(self, chunk: List[str]) -> str:
        items = [json.loads(text) for text in chunk]
        return json.dumps(items, ensure_ascii=False, indent=self.json_indent) + "\n"


class FastaSplitter(Splitter):
    """Split a FASTA file by record (header line starting with ``>`` or ``#``)."""

    name = "fasta"
    slice_extension = ".fasta"

    def elements(self, path: str) -> Iterator[str]:
        record: List[str] = []
        with open_text(path) as handle:
            for raw in handle:
                line = raw if raw.endswith("\n") else raw + "\n"
                if line.startswith(">") or line.startswith("#"):
                    if record:
                        yield "".join(record)
                    record = [line]
                elif record:
                    record.append(line)
        if record:
            yield "".join(record)


_REGISTRY: dict[str, Callable[..., Splitter]] = {
    LineSplitter.name: LineSplitter,
    JsonSplitter.name: JsonSplitter,
    FastaSplitter.name: FastaSplitter,
}


def register_splitter(name: str, factory: Callable[..., Splitter]) -> None:
    """Register a custom splitter under ``name``."""
    _REGISTRY[name] = factory


def available_splitters() -> Iterable[str]:
    """Names of all registered splitters."""
    return sorted(_REGISTRY)


def get_splitter(name: str, **options: object) -> Splitter:
    """Instantiate the splitter registered under ``name``."""
    try:
        factory = _REGISTRY[name]
    except KeyError:
        raise SplitError(
            f"Unknown splitter {name!r}; available: {', '.join(available_splitters())}"
        ) from None
    return factory(**options)


def compute_slice_size(
    total_elements: int,
    total_slots: int,
    slice_factor: int,
    min_slice_size: int,
) -> int:
    """Pick the number of elements per slice.

    Same formula as the Java implementation: aim for ``slots * factor`` slices
    so that fast nodes can pick up extra work, then round down to a multiple of
    ``min_slice_size`` (never below it).
    """
    total_slots = max(1, total_slots)
    slice_factor = max(1, slice_factor)
    min_slice_size = max(1, min_slice_size)
    size = (total_elements - 1) // (total_slots * slice_factor) + 1
    if size > min_slice_size:
        size = size // min_slice_size * min_slice_size
    else:
        size = min_slice_size
    return max(1, size)
