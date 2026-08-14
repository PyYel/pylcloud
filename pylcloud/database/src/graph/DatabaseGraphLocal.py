import os
import json
import uuid
from copy import deepcopy
from typing import Optional, List, Dict, Any, Union
from datetime import datetime, timezone
from pathlib import Path

from .DatabaseGraph import DatabaseGraph
from pylcloud.logger import _config_logger


class DatabaseGraphLocal(DatabaseGraph):
    """
    In-memory graph database backed by a single local JSON file.

    File format (".ggraph.json")
    ----------------------------
    {
      "metadata": {
        "created_at": "2026-08-08T12:00:00+00:00",
        "updated_at": "2026-08-08T12:00:00+00:00"
      },
      "nodes": {
        "<node_id>": {
          "labels": ["Person"],
          "properties": {"name": "Alice", "age": 30}
        }
      },
      "edges": [
        {
          "id": "<edge_id>",
          "source": "<node_id>",
          "target": "<node_id>",
          "type": "KNOWS",
          "properties": {"since": 2020}
        }
      ]
    }

    node_id / edge_id are opaque strings (uuid4 hex by default, but callers
    may supply their own). An RDF triple (subject, predicate, object) maps
    to source=subject, type=predicate, target=object; a Neo4j node and
    relationship map directly onto a node and an edge.

    connect_database() reads the file into memory. Every mutating call
    (send_data / delete_data / update_data) overwrites the file on disk
    immediately, so it's always in sync with the in-memory graph.
    """

    def __init__(self, host: Union[Path, str]):
        """
        Initializes the helper and its logging.

        Parameters
        ----------
        graph_host: str
            The local path to the ggraph formated json file.
        """
        super().__init__()

        self.logger = _config_logger(logs_name="DatabaseGraphLocal")

        self.host = host
        self._graph: Dict[str, Any] = {"metadata": {}, "nodes": {}, "edges": []}

        return None

    def connect_database(
        self,
        host: str,
        create_if_missing: bool = True,
    ):
        """
        Loads the graph from a local ".ggraph.json" file into memory.

        Args:
            host: path to the local ".ggraph.json" file. Acts as the
                equivalent of a connection string for the Jena/Neo4j
                subclasses.
            create_if_missing: if True and the file doesn't exist, start
                from an empty graph and write it immediately.
        """
        self.host = host

        if os.path.exists(host):
            with open(host, "r", encoding="utf-8") as f:
                self._graph = json.load(f)
            self._graph.setdefault("metadata", {})
            self._graph.setdefault("nodes", {})
            self._graph.setdefault("edges", [])
            self.logger.info("Loaded graph from %s", host)
        elif create_if_missing:
            now = datetime.now(timezone.utc).isoformat()
            self._graph = {
                "metadata": {"created_at": now, "updated_at": now},
                "nodes": {},
                "edges": [],
            }
            self._save()
            self.logger.info("No graph found at %s, created a new one", host)
        else:
            raise FileNotFoundError(f"No graph file found at {host}")

        return True

    def disconnect_database(self):
        """
        Clears the in-memory graph. The file on disk already reflects the
        latest state, since every mutation is saved immediately.
        """
        self.host = None
        self._graph = {"metadata": {}, "nodes": {}, "edges": []}
        return True

    def _save(self):
        """Overwrites self.host with the current in-memory graph."""
        if self.host:
            with open(self.host, "w", encoding="utf-8") as f:
                json.dump(self._graph, f, indent=2, ensure_ascii=False, sort_keys=True)
            self.logger.debug(f"Saving graph to host: '{self.host}'")
        else:
            self.logger.error(f"Could not save graph, no host provided.")

    def describe_database(
        self,
    ) -> Dict[str, Any]:
        """
        Returns a summary of the graph: file path, node/edge counts,
        distinct labels and edge types.
        """
        nodes = self._graph["nodes"]
        edges = self._graph["edges"]

        labels = sorted(
            {label for n in nodes.values() for label in n.get("labels", [])}
        )
        edge_types = sorted({e.get("type") for e in edges if e.get("type") is not None})

        return {
            "host": self.host,
            "created_at": self._graph["metadata"].get("created_at"),
            "updated_at": self._graph["metadata"].get("updated_at"),
            "node_count": len(nodes),
            "edge_count": len(edges),
            "labels": labels,
            "edge_types": edge_types,
        }

    def query_data(
        self,
        node_id: Optional[str] = None,
        labels: Optional[List[str]] = None,
        properties: Optional[Dict[str, Any]] = None,
        edge_type: Optional[str] = None,
        source: Optional[str] = None,
        target: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> Dict[str, Any]:
        """
        Simple pattern-matching query over the in-memory graph.

        - If node_id is given: returns that single node (plus its edges).
        - Else if any of labels/properties are given: filters nodes.
        - If edge_type/source/target are given: filters edges by that
          triple pattern (any of the three may be None as a wildcard).
        - If nothing is given: returns the whole graph.

        Returns a dict with "nodes" (id -> node) and "edges" (list),
        matching the file format's shape.
        """
        nodes = self._graph["nodes"]
        edges = self._graph["edges"]

        if node_id is not None:
            match_nodes = {node_id: nodes[node_id]} if node_id in nodes else {}
            match_edges = [
                e for e in edges if e["source"] == node_id or e["target"] == node_id
            ]
            return {"nodes": deepcopy(match_nodes), "edges": deepcopy(match_edges)}

        if edge_type is not None or source is not None or target is not None:
            match_edges = [
                e
                for e in edges
                if (edge_type is None or e.get("type") == edge_type)
                and (source is None or e["source"] == source)
                and (target is None or e["target"] == target)
            ]
            if limit is not None:
                match_edges = match_edges[:limit]
            involved_ids = {e["source"] for e in match_edges} | {
                e["target"] for e in match_edges
            }
            match_nodes = {nid: nodes[nid] for nid in involved_ids if nid in nodes}
            return {"nodes": deepcopy(match_nodes), "edges": deepcopy(match_edges)}

        if labels is not None or properties is not None:
            match_nodes = {}
            for nid, n in nodes.items():
                if labels is not None and not set(labels).issubset(
                    set(n.get("labels", []))
                ):
                    continue
                if properties is not None and not all(
                    n.get("properties", {}).get(k) == v for k, v in properties.items()
                ):
                    continue
                match_nodes[nid] = n
                if limit is not None and len(match_nodes) >= limit:
                    break
            return {"nodes": deepcopy(match_nodes), "edges": []}

        # No filters: return everything.
        result_nodes = dict(list(nodes.items())[:limit]) if limit is not None else nodes
        return {"nodes": deepcopy(result_nodes), "edges": deepcopy(edges)}

    def send_data(
        self,
        nodes: Optional[Dict[str, Dict[str, Any]]] = None,
        edges: Optional[List[Dict[str, Any]]] = None,
    ) -> Dict[str, List[str]]:
        """
        Inserts (or upserts, by id) nodes and edges, then overwrites the
        file on disk.

        nodes: {node_id: {"labels": [...], "properties": {...}}}
               node_id is optional per-entry; pass a falsy key to
               auto-generate one.
        edges: [{"source": id, "target": id, "type": str,
                 "properties": {...}, "id": optional str}]

        Returns {"node_ids": [...], "edge_ids": [...]} actually written.
        """
        written_node_ids = []
        written_edge_ids = []

        for nid, payload in (nodes or {}).items():
            nid = nid or uuid.uuid4().hex
            self._graph["nodes"][nid] = {
                "labels": list(payload.get("labels", [])),
                "properties": dict(payload.get("properties", {})),
            }
            written_node_ids.append(nid)

        for edge in edges or []:
            if "source" not in edge or "target" not in edge:
                raise ValueError("Each edge requires 'source' and 'target' node ids")
            if (
                edge["source"] not in self._graph["nodes"]
                or edge["target"] not in self._graph["nodes"]
            ):
                raise ValueError("Edge source/target must reference existing node ids")

            eid = edge.get("id") or uuid.uuid4().hex
            self._graph["edges"].append(
                {
                    "id": eid,
                    "source": edge["source"],
                    "target": edge["target"],
                    "type": edge.get("type"),
                    "properties": dict(edge.get("properties", {})),
                }
            )
            written_edge_ids.append(eid)

        self._graph["metadata"]["updated_at"] = datetime.now(timezone.utc).isoformat()
        self._save()

        return {"node_ids": written_node_ids, "edge_ids": written_edge_ids}

    def delete_data(
        self,
        node_ids: Optional[List[str]] = None,
        edge_ids: Optional[List[str]] = None,
    ) -> Dict[str, int]:
        """
        Deletes nodes by id (cascading to any edges touching them) and/or
        edges by id, then overwrites the file on disk.
        """

        deleted_nodes = 0
        deleted_edges = 0

        if node_ids:
            node_id_set = set(node_ids)
            for nid in node_id_set:
                if self._graph["nodes"].pop(nid, None) is not None:
                    deleted_nodes += 1
            before = len(self._graph["edges"])
            self._graph["edges"] = [
                e
                for e in self._graph["edges"]
                if e["source"] not in node_id_set and e["target"] not in node_id_set
            ]
            deleted_edges += before - len(self._graph["edges"])

        if edge_ids:
            edge_id_set = set(edge_ids)
            before = len(self._graph["edges"])
            self._graph["edges"] = [
                e for e in self._graph["edges"] if e["id"] not in edge_id_set
            ]
            deleted_edges += before - len(self._graph["edges"])

        self._graph["metadata"]["updated_at"] = datetime.now(timezone.utc).isoformat()
        self._save()

        return {"deleted_nodes": deleted_nodes, "deleted_edges": deleted_edges}

    def update_data(
        self,
        node_id: Optional[str] = None,
        edge_id: Optional[str] = None,
        labels: Optional[List[str]] = None,
        properties: Optional[Dict[str, Any]] = None,
        replace: bool = False,
    ) -> bool:
        """
        Updates a single node or edge's labels/properties, then overwrites
        the file on disk.

        properties are merged into the existing dict unless replace=True,
        in which case they overwrite it entirely. labels always replace
        (when provided) since a node's label set is small and explicit.
        """
        if node_id is not None:
            node = self._graph["nodes"].get(node_id)
            if node is None:
                raise KeyError(f"No node with id {node_id}")
            if labels is not None:
                node["labels"] = list(labels)
            if properties is not None:
                node["properties"] = (
                    dict(properties)
                    if replace
                    else {**node.get("properties", {}), **properties}
                )

        elif edge_id is not None:
            edge = next((e for e in self._graph["edges"] if e["id"] == edge_id), None)
            if edge is None:
                raise KeyError(f"No edge with id {edge_id}")
            if properties is not None:
                edge["properties"] = (
                    dict(properties)
                    if replace
                    else {**edge.get("properties", {}), **properties}
                )

        else:
            raise ValueError("update_data requires node_id or edge_id")

        self._graph["metadata"]["updated_at"] = datetime.now(timezone.utc).isoformat()
        self._save()

        return True
