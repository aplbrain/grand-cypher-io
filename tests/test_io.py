import io

import networkx as nx
import pytest

from grand_cypher_io import (
    graph_to_opencypher_buffers,
    opencypher_buffers_to_graph,
    opencypher_iterators_to_graph,
)


def test_export_simple_graph():
    graph = nx.Graph()
    graph.add_node(0, name="Jordan")
    graph.add_node(1, name="APL")
    graph.add_edge(0, 1, __type__="works_at", since=2020)

    vertices, edges = graph_to_opencypher_buffers(graph)

    assert vertices.read() == (
        ":ID,:LABEL,name:String\n0,Vertex,Jordan\n1,Vertex,APL\n"
    )
    assert edges.read() == (":START_ID,:END_ID,:TYPE,since:Int\n0,1,works_at,2020\n")


@pytest.mark.parametrize("graph_type", [nx.MultiGraph, nx.MultiDiGraph])
def test_round_trip_multigraph_preserves_parallel_edges(graph_type):
    graph = graph_type()
    graph.add_edge("a", "b", __type__="LIKES", weight=1)
    graph.add_edge("a", "b", __type__="KNOWS", weight=2)

    vertices, edges = graph_to_opencypher_buffers(graph)
    restored = opencypher_buffers_to_graph(vertices, edges)

    assert isinstance(restored, nx.MultiDiGraph)
    assert restored.number_of_edges("a", "b") == 2
    assert {
        (attributes["__type__"], attributes["weight"])
        for _, _, attributes in restored.edges(data=True)
    } == {("LIKES", 1), ("KNOWS", 2)}


def test_round_trip_quotes_newlines_types_and_labels():
    graph = nx.DiGraph()
    graph.add_node(
        "person,1",
        __labels__={"Person", "Researcher"},
        active=True,
        bio='Says "hello"\non two lines',
        score=4.5,
    )
    graph.add_node("org\n2", __labels__="Organization")
    graph.add_edge("person,1", "org\n2", __type__="WORKS,AT", since=2020)

    vertices, edges = graph_to_opencypher_buffers(graph)
    restored = opencypher_buffers_to_graph(vertices, edges)

    assert restored.nodes["person,1"] == {
        "__labels__": {"Person", "Researcher"},
        "active": True,
        "bio": 'Says "hello"\non two lines',
        "score": 4.5,
    }
    assert restored.nodes["org\n2"]["__labels__"] == {"Organization"}
    assert restored.edges["person,1", "org\n2", 0] == {
        "__type__": "WORKS,AT",
        "since": 2020,
    }


def test_import_reordered_grouped_headers():
    vertices = io.StringIO(
        "name:String,:LABEL,:ID(Person),age:Int\nJordan,Person,p1,42\n"
    )
    edges = io.StringIO(
        ":TYPE,weight:Float,:END_ID(Person),:START_ID(Person)\nKNOWS,0.5,p1,p1\n"
    )

    graph = opencypher_buffers_to_graph(vertices, edges)

    assert graph.nodes["p1"] == {
        "__labels__": {"Person"},
        "name": "Jordan",
        "age": 42,
    }
    assert graph.edges["p1", "p1", 0] == {"__type__": "KNOWS", "weight": 0.5}


def test_iterator_property_columns_and_positional_graph_are_compatible():
    destination = nx.Graph()
    graph = opencypher_iterators_to_graph(
        iter([("a", "Person", "42")]),
        iter([("a", "a", "KNOWS", "0.5")]),
        ["age:Int"],
        ["weight:Float"],
        destination,
    )

    assert graph is destination
    assert graph.nodes["a"]["age"] == 42
    assert graph.edges["a", "a"]["weight"] == 0.5


def test_simple_graph_destination_rejects_parallel_relationships():
    with pytest.raises(ValueError, match="Parallel relationships require"):
        opencypher_iterators_to_graph(
            iter([("a", "Vertex"), ("b", "Vertex")]),
            iter([("a", "b", "FIRST"), ("a", "b", "SECOND")]),
            to_graph=nx.DiGraph(),
        )


def test_simple_graph_destination_accepts_distinct_relationships():
    destination = nx.DiGraph()
    graph = opencypher_iterators_to_graph(
        iter([("a", "Vertex"), ("b", "Vertex"), ("c", "Vertex")]),
        iter([("a", "b", "FIRST"), ("a", "c", "SECOND")]),
        to_graph=destination,
    )
    assert graph is destination
    assert set(graph.edges) == {("a", "b"), ("a", "c")}


def test_iterator_custom_endpoint_columns():
    graph = opencypher_iterators_to_graph(
        iter([("a", "Vertex"), ("b", "Vertex")]),
        iter([("a", "b", "LINK")]),
        edge_source_column="source",
        edge_target_column="target",
    )
    assert set(graph.edges()) == {("a", "b")}


def test_multiple_buffers_with_and_without_headers():
    vertices = [
        io.StringIO(":ID,:LABEL\na,Vertex\n"),
        io.StringIO(":ID,:LABEL\nb,Vertex\n"),
        io.StringIO("c,Vertex\nd,Vertex\n"),
    ]
    edges = [
        io.StringIO(":START_ID,:END_ID,:TYPE\na,b,LINK\n"),
        io.StringIO("c,d,LINK\n"),
    ]

    graph = opencypher_buffers_to_graph(vertices, edges)

    assert set(graph) == {"a", "b", "c", "d"}
    assert set(graph.edges()) == {("a", "b"), ("c", "d")}


def test_rejects_mismatched_buffer_headers():
    vertices = [
        io.StringIO(":ID,:LABEL,name:String\na,Vertex,A\n"),
        io.StringIO(":ID,:LABEL,age:Int\nb,Vertex,2\n"),
    ]
    with pytest.raises(ValueError, match="mismatched CSV headers"):
        opencypher_buffers_to_graph(vertices, io.StringIO(":START_ID,:END_ID,:TYPE\n"))


@pytest.mark.parametrize("behavior, edge_count", [("add", 1), ("skip", 0)])
def test_missing_vertex_behavior(behavior, edge_count):
    graph = opencypher_iterators_to_graph(
        iter([("a", "Vertex")]),
        iter([("a", "missing", "LINK")]),
        missing_vertex_behavior=behavior,
    )
    assert graph.number_of_edges() == edge_count
    assert ("missing" in graph) is (behavior == "add")


def test_missing_vertex_error():
    with pytest.raises(ValueError, match="Vertices not in graph: missing"):
        opencypher_iterators_to_graph(
            iter([("a", "Vertex")]),
            iter([("a", "missing", "LINK")]),
            missing_vertex_behavior="error",
        )


def test_rejects_invalid_behavior_and_malformed_rows():
    with pytest.raises(ValueError, match="missing_vertex_behavior"):
        opencypher_iterators_to_graph(iter([]), iter([]), missing_vertex_behavior="x")
    with pytest.raises(ValueError, match="3 columns; expected 2"):
        opencypher_iterators_to_graph(iter([("a", "Vertex", "extra")]), iter([]))


def test_rejects_missing_and_duplicate_required_columns():
    with pytest.raises(ValueError, match="Missing required columns: :LABEL"):
        opencypher_buffers_to_graph(
            io.StringIO(":ID\n"),
            io.StringIO(":START_ID,:END_ID,:TYPE\n"),
        )
    with pytest.raises(ValueError, match="Duplicate :ID column"):
        opencypher_buffers_to_graph(
            io.StringIO(":ID,:ID,:LABEL\n"),
            io.StringIO(":START_ID,:END_ID,:TYPE\n"),
        )


def test_rejects_duplicate_properties_and_malformed_reserved_columns():
    with pytest.raises(ValueError, match="Duplicate property column: 'name'"):
        opencypher_buffers_to_graph(
            io.StringIO(":ID,:LABEL,name:String,name:Int\n"),
            io.StringIO(":START_ID,:END_ID,:TYPE\n"),
        )
    with pytest.raises(ValueError, match="Invalid reserved column"):
        opencypher_buffers_to_graph(
            io.StringIO(":ID(group,:LABEL\n"),
            io.StringIO(":START_ID,:END_ID,:TYPE\n"),
        )
    with pytest.raises(ValueError, match="Invalid reserved column"):
        opencypher_buffers_to_graph(
            io.StringIO(":ID,:LABEL\n"),
            io.StringIO(":START_ID,:END_ID,:TYPE(group)\n"),
        )


def test_rejects_empty_inputs():
    with pytest.raises(ValueError, match="At least one input buffer"):
        opencypher_buffers_to_graph([], io.StringIO(":START_ID,:END_ID,:TYPE\n"))


def test_rejects_empty_files_invalid_booleans_and_invalid_columns():
    with pytest.raises(ValueError, match="first input buffer is empty"):
        opencypher_buffers_to_graph(
            io.StringIO(), io.StringIO(":START_ID,:END_ID,:TYPE\n")
        )
    with pytest.raises(ValueError, match="Invalid Boolean value"):
        opencypher_iterators_to_graph(
            iter([("a", "Vertex", "maybe")]),
            iter([]),
            vertex_attributes=["active:Boolean"],
        )
    with pytest.raises(ValueError, match="Invalid reserved column"):
        opencypher_buffers_to_graph(
            io.StringIO(":ID,:LABEL,:\n"),
            io.StringIO(":START_ID,:END_ID,:TYPE\n"),
        )


def test_export_mixed_types_and_caller_owned_buffers():
    graph = nx.Graph()
    graph.add_node("a", value=True, unknown=object())
    graph.add_node("b", value=2)
    vertices = io.StringIO(newline="")
    edges = io.StringIO(newline="")

    returned_vertices, returned_edges = graph_to_opencypher_buffers(
        graph,
        vertex_output_file_or_writeable_buffer=vertices,
        edge_output_file_or_writeable_buffer=edges,
    )

    assert returned_vertices is vertices and not vertices.closed
    assert returned_edges is edges and not edges.closed
    assert vertices.read().startswith(":ID,:LABEL,unknown:String,value:Int\n")


def test_none_does_not_force_later_values_to_string():
    graph = nx.Graph()
    graph.add_node("a", value=None)
    graph.add_node("b", value=2)

    vertices, _ = graph_to_opencypher_buffers(graph)

    assert vertices.readline() == ":ID,:LABEL,value:Int\n"


def test_path_outputs_and_inputs(tmp_path):
    graph = nx.DiGraph([("a", "b")])
    vertex_path = tmp_path / "vertices.csv"
    edge_path = tmp_path / "edges.csv"

    vertex_result, edge_result = graph_to_opencypher_buffers(
        graph,
        vertex_output_file_or_writeable_buffer=vertex_path,
        edge_output_file_or_writeable_buffer=edge_path,
    )

    assert vertex_result == vertex_path
    assert edge_result == edge_path
    restored = opencypher_buffers_to_graph(vertex_path, edge_path)
    assert set(restored.edges()) == {("a", "b")}
