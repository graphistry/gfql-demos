"""Neighborhood queries with GFQL on the Polars engine."""
import graphistry
import polars as pl
from graphistry.Plottable import Plottable

OUTGOING = "MATCH (a)-[r]->(b) WHERE a.id = $seed RETURN b.actor AS actor, r.kind AS kind"
INCOMING = "MATCH (a)-[r]->(b) WHERE b.id = $seed RETURN a.actor AS actor, r.kind AS kind"


def graph(nodes: pl.DataFrame, edges: pl.DataFrame) -> Plottable:
    return graphistry.edges(edges, "src", "dst").nodes(nodes, "id")


def neighbors(release_graph: Plottable, cypher: str, seed: int) -> list[tuple[str, str]]:
    """One (actor, kind) row per matching edge, so parallel interactions stay separate."""
    rows = release_graph.gfql(cypher, engine="polars", params={"seed": seed})._nodes
    if not isinstance(rows, pl.DataFrame):
        raise TypeError("the query left the Polars engine")
    return sorted(rows.select("actor", "kind").rows())
