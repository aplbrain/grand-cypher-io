import csv
import pathlib
import re
from collections.abc import Iterable, Iterator, Sequence
from contextlib import ExitStack
from io import StringIO
from typing import Any, Literal, TextIO, TypeAlias

import networkx as nx
from tqdm.auto import tqdm

FilePointer: TypeAlias = str | pathlib.Path
BufferInput: TypeAlias = FilePointer | TextIO | Sequence[FilePointer | TextIO]
_FORBIDDEN_ATTR_NAMES = {"__labels__", "__type__"}
_ARRAY_DELIM = ";"
_RESERVED_COLUMNS = {":ID", ":LABEL", ":START_ID", ":END_ID", ":TYPE"}
_GROUPED_COLUMN = re.compile(r"^(:ID|:START_ID|:END_ID)\([^)]+\)$")


def _get_opencypher_dtype(dtype: Any, allow_datetime: bool = False) -> str:
    """Convert a Python data type to an OpenCypher data type."""
    if dtype in (bool, "bool", "boolean"):
        return "Boolean"
    if dtype in (int, "int", "integer", "int8", "int16", "int32"):
        return "Int"
    if dtype in ("long", "int64"):
        return "Long"
    if dtype in (float, "float"):
        return "Float"
    if dtype == "date" and allow_datetime:
        return "DateTime"
    return "String"


def _narrowest_type(type1: Any, type2: Any) -> Any:
    """Return a type capable of representing values of both input types."""
    if type1 == type2:
        return type1
    if str in (type1, type2):
        return str
    if {type1, type2} <= {bool, int}:
        return int
    if type1 in (bool, int, float) and type2 in (bool, int, float):
        return float
    return str


def _comma_separated_to_tuple(value: str) -> tuple[str, ...]:
    """Parse one CSV record."""
    rows = list(csv.reader(StringIO(value)))
    if len(rows) != 1:
        raise ValueError("Expected exactly one CSV record.")
    return tuple(rows[0])


def _attribute_schema(items: Iterable[dict[str, Any]]) -> list[tuple[str, str]]:
    types: dict[str, Any] = {}
    for attributes in items:
        for name, value in attributes.items():
            if name in _FORBIDDEN_ATTR_NAMES:
                continue
            if value is None:
                types.setdefault(name, None)
                continue
            value_type = type(value)
            types[name] = (
                value_type
                if types.get(name) is None
                else _narrowest_type(types[name], value_type)
            )
    return [(name, _get_opencypher_dtype(types[name] or str)) for name in sorted(types)]


def _labels(value: Any, default: str) -> str:
    if value is None:
        return default
    if isinstance(value, str):
        return value
    return _ARRAY_DELIM.join(sorted(str(label) for label in value))


def _open_output(value: FilePointer | TextIO | None) -> tuple[TextIO, bool]:
    if value is None:
        return StringIO(newline=""), False
    if isinstance(value, (str, pathlib.Path)):
        return open(value, "w", encoding="utf-8", newline=""), True
    return value, False


def graph_to_opencypher_buffers(
    graph: nx.Graph,
    default_vertex_label: str = "Vertex",
    default_edge_type: str = "Edge",
    vertex_output_file_or_writeable_buffer: FilePointer | TextIO | None = None,
    edge_output_file_or_writeable_buffer: FilePointer | TextIO | None = None,
) -> tuple[FilePointer | TextIO, FilePointer | TextIO]:
    """Write a NetworkX graph to OpenCypher-compatible CSV buffers."""
    vertex_buffer, close_vertex = _open_output(vertex_output_file_or_writeable_buffer)
    edge_buffer, close_edge = _open_output(edge_output_file_or_writeable_buffer)
    try:
        vertex_schema = _attribute_schema(
            attributes for _, attributes in graph.nodes(data=True)
        )
        edge_records = (
            graph.edges(data=True, keys=True)
            if graph.is_multigraph()
            else graph.edges(data=True)
        )
        edge_schema = _attribute_schema(record[-1] for record in edge_records)

        vertex_writer = csv.writer(vertex_buffer, lineterminator="\n")
        vertex_writer.writerow(
            [":ID", ":LABEL", *(f"{name}:{kind}" for name, kind in vertex_schema)]
        )
        for vertex, attributes in graph.nodes(data=True):
            vertex_writer.writerow(
                [
                    vertex,
                    _labels(attributes.get("__labels__"), default_vertex_label),
                    *(attributes.get(name, "") for name, _ in vertex_schema),
                ]
            )

        edge_writer = csv.writer(edge_buffer, lineterminator="\n")
        edge_writer.writerow(
            [
                ":START_ID",
                ":END_ID",
                ":TYPE",
                *(f"{name}:{kind}" for name, kind in edge_schema),
            ]
        )
        edge_records = (
            graph.edges(data=True, keys=True)
            if graph.is_multigraph()
            else graph.edges(data=True)
        )
        for edge in edge_records:
            source, target, attributes = edge[0], edge[1], edge[-1]
            edge_writer.writerow(
                [
                    source,
                    target,
                    attributes.get("__type__", default_edge_type),
                    *(attributes.get(name, "") for name, _ in edge_schema),
                ]
            )

        for buffer, should_close in (
            (vertex_buffer, close_vertex),
            (edge_buffer, close_edge),
        ):
            buffer.flush()
            if not should_close:
                buffer.seek(0)

        # Path outputs are destinations, while returned buffers remain readable.
        return (
            vertex_output_file_or_writeable_buffer if close_vertex else vertex_buffer,
            edge_output_file_or_writeable_buffer if close_edge else edge_buffer,
        )
    finally:
        if close_vertex:
            vertex_buffer.close()
        if close_edge:
            edge_buffer.close()


def _var_and_type(value: str) -> tuple[str, str]:
    name, separator, value_type = value.partition(":")
    return name, value_type if separator else ""


def _convert(value: str, value_type: str) -> Any:
    if value == "":
        return ""
    kind = value_type.casefold()
    if kind in {"int", "integer", "long"}:
        return int(value)
    if kind in {"float", "double"}:
        return float(value)
    if kind in {"bool", "boolean"}:
        normalized = value.casefold()
        if normalized not in {"true", "false"}:
            raise ValueError(f"Invalid Boolean value: {value!r}")
        return normalized == "true"
    return value


def _column_kind(column: str) -> str | None:
    if column in _RESERVED_COLUMNS:
        return column
    match = _GROUPED_COLUMN.fullmatch(column)
    if match:
        return match.group(1)
    if column.startswith(":"):
        raise ValueError(f"Invalid reserved column: {column!r}")
    return None


def _schema(
    header: Sequence[str], required: set[str]
) -> tuple[dict[str, int], list[tuple[int, str, str]]]:
    reserved: dict[str, int] = {}
    attributes: list[tuple[int, str, str]] = []
    attribute_names: set[str] = set()
    for index, column in enumerate(header):
        kind = _column_kind(column)
        if kind:
            if kind in reserved:
                raise ValueError(f"Duplicate {kind} column.")
            reserved[kind] = index
        else:
            name, value_type = _var_and_type(column)
            if not name:
                raise ValueError(f"Invalid column: {column!r}")
            if name in attribute_names:
                raise ValueError(f"Duplicate property column: {name!r}")
            attribute_names.add(name)
            attributes.append((index, name, value_type))
    missing = required - reserved.keys()
    if missing:
        raise ValueError(f"Missing required columns: {', '.join(sorted(missing))}")
    return reserved, attributes


def _validate_width(row: Sequence[str], header: Sequence[str], record: int) -> None:
    if len(row) != len(header):
        raise ValueError(
            f"CSV record {record} has {len(row)} columns; expected {len(header)}."
        )


def opencypher_iterators_to_graph(
    vertex_iterator: Iterator[tuple],
    edge_iterator: Iterator[tuple],
    vertex_attributes: list[str] | None = None,
    edge_attributes: list[str] | None = None,
    to_graph: nx.Graph | None = None,
    *,
    edge_source_column: str = ":START_ID",
    edge_target_column: str = ":END_ID",
    missing_vertex_behavior: Literal["skip", "add", "error"] = "add",
    progress: bool = False,
) -> nx.Graph:
    """Construct a graph from row iterators and their column definitions."""
    if missing_vertex_behavior not in {"skip", "add", "error"}:
        raise ValueError("missing_vertex_behavior must be 'skip', 'add', or 'error'.")

    vertex_header = [":ID", ":LABEL", *(vertex_attributes or [])]
    edge_header = [
        edge_source_column,
        edge_target_column,
        ":TYPE",
        *(edge_attributes or []),
    ]
    vertex_columns, vertex_properties = _schema(vertex_header, {":ID", ":LABEL"})
    edge_columns, edge_properties = _schema_with_edge_columns(
        edge_header, edge_source_column, edge_target_column
    )

    return _rows_to_graph(
        vertex_iterator,
        edge_iterator,
        vertex_header,
        edge_header,
        vertex_columns,
        vertex_properties,
        edge_columns,
        edge_properties,
        to_graph,
        missing_vertex_behavior,
        progress,
    )


def _rows_to_graph(
    vertex_iterator: Iterator[tuple],
    edge_iterator: Iterator[tuple],
    vertex_header: Sequence[str],
    edge_header: Sequence[str],
    vertex_columns: dict[str, int],
    vertex_properties: list[tuple[int, str, str]],
    edge_columns: dict[str, int],
    edge_properties: list[tuple[int, str, str]],
    to_graph: nx.Graph | None,
    missing_vertex_behavior: Literal["skip", "add", "error"],
    progress: bool,
) -> nx.Graph:
    if missing_vertex_behavior not in {"skip", "add", "error"}:
        raise ValueError("missing_vertex_behavior must be 'skip', 'add', or 'error'.")
    graph = to_graph if to_graph is not None else nx.MultiDiGraph()
    vertices = tqdm(vertex_iterator, desc="Vertices") if progress else vertex_iterator
    for record, vertex in enumerate(vertices, start=2):
        _validate_width(vertex, vertex_header, record)
        attributes = {
            name: _convert(vertex[index], value_type)
            for index, name, value_type in vertex_properties
            if vertex[index] != ""
        }
        labels = vertex[vertex_columns[":LABEL"]]
        graph.add_node(
            vertex[vertex_columns[":ID"]],
            __labels__=set(labels.split(_ARRAY_DELIM)) if labels else set(),
            **attributes,
        )

    edges = tqdm(edge_iterator, desc="Edges") if progress else edge_iterator
    for record, edge in enumerate(edges, start=2):
        _validate_width(edge, edge_header, record)
        source = edge[edge_columns[":START_ID"]]
        target = edge[edge_columns[":END_ID"]]
        missing = [vertex for vertex in (source, target) if vertex not in graph]
        if missing_vertex_behavior == "error" and missing:
            raise ValueError(f"Vertices not in graph: {', '.join(missing)}")
        if missing_vertex_behavior == "skip" and missing:
            continue
        if not graph.is_multigraph() and graph.has_edge(source, target):
            raise ValueError(
                "Parallel relationships require a MultiGraph or MultiDiGraph "
                "destination."
            )
        attributes = {
            name: _convert(edge[index], value_type)
            for index, name, value_type in edge_properties
            if edge[index] != ""
        }
        graph.add_edge(
            source,
            target,
            __type__=edge[edge_columns[":TYPE"]],
            **attributes,
        )
    return graph


def _schema_with_edge_columns(
    header: Sequence[str], source_column: str, target_column: str
) -> tuple[dict[str, int], list[tuple[int, str, str]]]:
    normalized = [
        ":START_ID"
        if column == source_column
        else ":END_ID"
        if column == target_column
        else column
        for column in header
    ]
    return _schema(normalized, {":START_ID", ":END_ID", ":TYPE"})


def _headers_to_graph(
    vertex_iterator: Iterator[tuple],
    edge_iterator: Iterator[tuple],
    vertex_header: list[str],
    edge_header: list[str],
    to_graph: nx.Graph | None,
    missing_vertex_behavior: Literal["skip", "add", "error"] = "add",
    progress: bool = False,
) -> nx.Graph:
    vertex_columns, vertex_properties = _schema(vertex_header, {":ID", ":LABEL"})
    edge_columns, edge_properties = _schema(
        edge_header, {":START_ID", ":END_ID", ":TYPE"}
    )
    return _rows_to_graph(
        vertex_iterator,
        edge_iterator,
        vertex_header,
        edge_header,
        vertex_columns,
        vertex_properties,
        edge_columns,
        edge_properties,
        to_graph,
        missing_vertex_behavior,
        progress,
    )


def _open_input(value: FilePointer | TextIO, stack: ExitStack) -> TextIO:
    if isinstance(value, (str, pathlib.Path)):
        return stack.enter_context(open(value, encoding="utf-8", newline=""))
    value.seek(0)
    return value


def _read_buffers(
    inputs: BufferInput, stack: ExitStack
) -> tuple[list[str], Iterator[tuple[str, ...]]]:
    values = (
        list(inputs)
        if isinstance(inputs, Sequence) and not isinstance(inputs, (str, pathlib.Path))
        else [inputs]
    )
    if not values:
        raise ValueError("At least one input buffer is required.")
    buffers = [_open_input(value, stack) for value in values]
    readers = [csv.reader(buffer) for buffer in buffers]
    try:
        header = next(readers[0])
    except StopIteration as error:
        raise ValueError("The first input buffer is empty.") from error
    if not header:
        raise ValueError("The CSV header is empty.")

    def rows() -> Iterator[tuple[str, ...]]:
        yield from (tuple(row) for row in readers[0])
        for reader in readers[1:]:
            try:
                first = next(reader)
            except StopIteration:
                continue
            if first == header:
                continue
            try:
                looks_like_header = any(_column_kind(column) for column in first)
            except ValueError:
                looks_like_header = True
            if looks_like_header:
                raise ValueError("Input buffers have mismatched CSV headers.")
            if first != header:
                yield tuple(first)
            yield from (tuple(row) for row in reader)

    return header, rows()


def _get_nbuffer_header_and_tuple_iterator(
    in_buffer: BufferInput,
) -> tuple[list[str], Iterator[tuple[str, ...]]]:
    """Return a header and streaming rows from one or more caller-owned buffers."""
    stack = ExitStack()
    header, rows = _read_buffers(in_buffer, stack)

    def managed_rows() -> Iterator[tuple[str, ...]]:
        with stack:
            yield from rows

    return header, managed_rows()


def opencypher_buffers_to_graph(
    vertex_buffer: BufferInput,
    edge_buffer: BufferInput,
    to_graph: nx.Graph | None = None,
    **kwargs: Any,
) -> nx.Graph:
    """Import OpenCypher-formatted vertex and edge CSV data."""
    with ExitStack() as stack:
        vertex_header, vertices = _read_buffers(vertex_buffer, stack)
        edge_header, edges = _read_buffers(edge_buffer, stack)
        return _headers_to_graph(
            vertices,
            edges,
            vertex_header,
            edge_header,
            to_graph,
            **kwargs,
        )


__all__ = [
    "graph_to_opencypher_buffers",
    "opencypher_buffers_to_graph",
    "opencypher_iterators_to_graph",
]
