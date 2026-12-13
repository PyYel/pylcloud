import uuid
from typing import Any, Literal, Optional, Sequence, Union

from .Database import Database
from pylcloud.logger import _config_logger

# Each client library is optional: the backend is picked from what is installed
try:
    from elasticsearch import Elasticsearch, helpers as es_helpers
except ImportError:
    Elasticsearch = es_helpers = None

try:
    from opensearchpy import (
        OpenSearch,
        AWSV4SignerAuth,
        RequestsHttpConnection,
        helpers as os_helpers,
    )
except ImportError:
    OpenSearch = AWSV4SignerAuth = RequestsHttpConnection = os_helpers = None


class DatabaseSearch(Database):
    """
    A universal connector for Elasticsearch and OpenSearch.

    Records are flat dictionaries. ``_id`` holds the document id.
    """

    def __init__(
        self,
        host: str = "http://localhost:9200",
        user: Optional[str] = None,
        password: Optional[str] = None,
        engine: Optional[Literal["elasticsearch", "opensearch"]] = None,
        aws_region: Optional[str] = None,
        verify_certs: bool = True,
        vector_field: str = "vector",
        *args,
        **kwargs,
    ) -> None:
        """
        Initialise the search connector.

        Parameters
        ----------
        host: str
            The cluster URL.
        user: str, optional
            Basic auth user.
        password: str, optional
            Basic auth password.
        engine: {'elasticsearch', 'opensearch'}, optional
            When omitted: ``opensearch`` if ``aws_region`` is set, otherwise whichever library
            imports (elasticsearch first). Set it explicitly when both libraries are installed
            and the server is OpenSearch.
        aws_region: str, optional
            AWS region. With OpenSearch, switches to IAM authentication.
        verify_certs: bool, default=True
            Set to False for self signed certificates.
        vector_field: str, default="vector"
            The document field holding the embedding.
        """
        super().__init__(*args, **kwargs)
        self.logger = _config_logger("DatabaseSearch")
        self.host = host
        self.user = user
        self.password = password
        self.aws_region = aws_region
        self.verify_certs = verify_certs
        self.vector_field = vector_field
        if engine is None:
            if aws_region or Elasticsearch is None:
                engine = "opensearch"
            else:
                engine = "elasticsearch"
        self.engine = engine
        self.client: Any = None

        self.connect()

    def connect(self) -> Any:
        """Create the client of the selected engine."""
        if self.client is not None:
            return self.client

        if self.engine not in ("elasticsearch", "opensearch"):
            raise ValueError(f"Unsupported engine: {self.engine}")
        if (Elasticsearch if self.engine == "elasticsearch" else OpenSearch) is None:
            raise ImportError(f"Missing client library: pip install pylcloud[{self.engine}]")

        https = self.host.startswith("https")
        if self.engine == "elasticsearch":
            options: dict[str, Any] = {}
            if self.user:
                options["basic_auth"] = (self.user, self.password)
            if https and not self.verify_certs:
                options["verify_certs"] = False
            self.client = Elasticsearch(self.host, **options)

        else:
            options = {"hosts": [self.host], "use_ssl": https, "verify_certs": self.verify_certs}
            if self.aws_region:
                import boto3

                credentials = boto3.Session().get_credentials()
                options["http_auth"] = AWSV4SignerAuth(credentials, self.aws_region, "es")
                options["connection_class"] = RequestsHttpConnection
            elif self.user:
                options["http_auth"] = (self.user, self.password)
            self.client = OpenSearch(**options)

        self.logger.info(f"Created {self.engine} client for '{self.host}'.")
        return self.client

    def disconnect(self) -> None:
        """Close the client."""
        if self.client is not None:
            self.client.close()
            self.client = None

    def describe(self) -> list[str]:
        """List the index names (system indexes excluded)."""
        rows = self.client.cat.indices(format="json")
        return [row["index"] for row in rows if not row["index"].startswith(".")]

    def create_index(
        self,
        index_name: str,
        dimension: Optional[int] = None,
        metric: str = "cosine",
        mappings: Optional[dict] = None,
    ) -> None:
        """
        Create an index. Only needed for vector search, or to type fields explicitly.

        Parameters
        ----------
        index_name: str
            The name of the index.
        dimension: int, optional
            Size of the embeddings stored in ``vector_field``.
        metric: str, default="cosine"
            ``'cosine'`` or ``'euclidean'``.
        mappings: dict, optional
            Field definitions, e.g. ``{"status": {"type": "keyword"}}``.
        """
        if metric not in ("cosine", "euclidean"):
            raise ValueError("metric must be 'cosine' or 'euclidean'.")

        properties = dict(mappings or {})
        if self.engine == "elasticsearch":
            if dimension:
                properties[self.vector_field] = {
                    "type": "dense_vector",
                    "dims": dimension,
                    "index": True,
                    "similarity": "cosine" if metric == "cosine" else "l2_norm",
                }
            self.client.indices.create(index=index_name, mappings={"properties": properties})
            return

        body: dict[str, Any] = {"mappings": {"properties": properties}}
        if dimension:
            body["settings"] = {"index.knn": True}
            properties[self.vector_field] = {
                "type": "knn_vector",
                "dimension": dimension,
                "method": {
                    "name": "hnsw",
                    "engine": "lucene",
                    "space_type": "cosinesimil" if metric == "cosine" else "l2",
                },
            }
        self.client.indices.create(index=index_name, body=body)

    def drop_index(self, index_name: str) -> None:
        """Delete an index and all its content."""
        self.client.indices.delete(index=index_name)

    def create(
        self,
        index_name: str,
        values: Optional[Union[dict, list[dict]]] = None,
        **kwargs: Any,
    ) -> list[str]:
        """
        Insert documents. A document with an existing ``_id`` is overwritten.

        Parameters
        ----------
        index_name: str
            The name of the target index.
        values: dict or list[dict], optional
            The document(s) to insert. An ``_id`` key sets the id, otherwise one is generated.
        **kwargs
            Field-value pairs to insert a single document.

        Returns
        -------
        list[str]
            The ids of the written documents.

        Examples
        --------
        >>> db.create("messages", text="hello", vector=[0.1, 0.2])
        >>> db.create("messages", values=[{"_id": "1", "text": "a"}, {"_id": "2", "text": "b"}])
        """
        payload = values if values is not None else kwargs
        if not payload:
            self.logger.warning("Create called with no values. Nothing to insert.")
            return []

        documents = [dict(d) for d in ([payload] if isinstance(payload, dict) else payload)]
        ids = [str(d.pop("_id", None) or uuid.uuid4().hex) for d in documents]

        actions = [{"_index": index_name, "_id": i, "_source": d} for i, d in zip(ids, documents)]
        helpers = es_helpers if self.engine == "elasticsearch" else os_helpers
        helpers.bulk(self.client, actions, refresh=True)

        return ids

    def read(
        self,
        index_name: str,
        where: Union[str, dict, None] = None,
        columns: Union[str, Sequence[str], None] = None,
        order_by: Union[str, Sequence[str], None] = None,
        limit: Optional[int] = None,
        vector: Optional[list[float]] = None,
        *args,
        **kwargs,
    ) -> list[dict[str, Any]]:
        """
        Retrieve documents, optionally by vector similarity.

        Parameters
        ----------
        index_name: str
            The name of the target index.
        where: str or dict, optional
            - Dict: exact match on every pair, a list value matches any of its items.
              On dynamically mapped text fields, use ``'field.keyword'``.
            - Str: a Lucene query string, e.g. ``"text:hello AND status:DRAFT"``.
        columns: str or list[str], optional
            Fields to return. Defaults to every field.
        order_by: str or list[str], optional
            Ordering, as ``"col"``, ``"col DESC"`` or ``"-col"``.
        limit: int, optional
            Maximum number of documents. Defaults to all, or 10 for a vector search.
        vector: list[float], optional
            Returns the nearest neighbours of this embedding among the documents matching ``where``.

        Returns
        -------
        list[dict]
            The documents, with their ``_id``. A vector search adds ``_score`` (higher is closer).

        Examples
        --------
        >>> db.read("messages", where={"conversation_id.keyword": cid}, order_by="-created_at", limit=1)
        >>> db.read("messages", vector=embedding, limit=5)
        """
        names = self._split_names(columns) if columns else []
        query = self._build_query(where)

        if vector is not None:
            k = limit or 10
            knn: dict[str, Any] = {"k": k}
            if where:
                knn["filter"] = query
            if self.engine == "elasticsearch":
                knn.update(field=self.vector_field, query_vector=vector)
                knn["num_candidates"] = min(max(k * 10, 100), 10000)
                body: dict[str, Any] = {"knn": knn, "size": k}
            else:
                knn["vector"] = vector
                body = {"query": {"knn": {self.vector_field: knn}}, "size": k}
        else:
            body = {"query": query}
            orders = self._parse_order_by(order_by)
            if orders:
                body["sort"] = [{n: {"order": "desc" if d else "asc"}} for n, d in orders]

        if names:
            body["_source"] = [n for n in names if n != "_id"] or False

        if vector is None and limit is None:
            # Scroll through every match
            helpers = es_helpers if self.engine == "elasticsearch" else os_helpers
            hits = helpers.scan(
                self.client, index=index_name, query=body, preserve_order=bool(order_by)
            )
        else:
            if vector is None:
                body["size"] = limit
            if self.engine == "elasticsearch":
                response = self.client.search(index=index_name, **body)
            else:
                response = self.client.search(index=index_name, body=body)
            hits = response["hits"]["hits"]

        records = []
        for hit in hits:
            record = {"_id": hit["_id"], **hit.get("_source", {})}
            if vector is not None:
                record["_score"] = hit["_score"]
            records.append(record)

        # A vector search is ranked by similarity: reorder its results only on demand
        if vector is not None:
            records = self._sort_records(records, order_by)
        if names:
            records = [{n: r[n] for n in names if n in r} for r in records]
        return records

    def update(
        self,
        index_name: str,
        where: Union[str, dict],
        values: Optional[dict] = None,
        **kwargs: Any,
    ) -> int:
        """
        Set fields on every matching document.

        Parameters
        ----------
        index_name: str
            The name of the target index.
        where: str or dict
            Which documents to update, see ``read``. Required to prevent blanket updates.
        values: dict, optional
            Fields and their new values.
        **kwargs
            Field-value pairs to set.

        Returns
        -------
        int
            The number of documents updated.
        """
        if not where:
            raise ValueError("An unrestricted UPDATE is not permitted. Provide a 'where' clause.")

        payload = dict(values if values is not None else kwargs)
        if not payload:
            self.logger.warning("Update called with no values. Nothing to update.")
            return 0
        if "_id" in payload:
            raise ValueError("'_id' cannot be updated.")

        query = self._build_query(where)
        script = {
            "lang": "painless",
            "source": "ctx._source.putAll(params.values)",
            "params": {"values": payload},
        }
        if self.engine == "elasticsearch":
            response = self.client.update_by_query(
                index=index_name, query=query, script=script, refresh=True
            )
        else:
            response = self.client.update_by_query(
                index=index_name, body={"query": query, "script": script}, refresh=True
            )
        return response["updated"]

    def delete(self, index_name: str, where: Union[str, dict], *args, **kwargs) -> int:
        """
        Delete every matching document.

        Parameters
        ----------
        index_name: str
            The name of the target index.
        where: str or dict
            Which documents to delete, see ``read``. Required to prevent blanket deletes.

        Returns
        -------
        int
            The number of documents deleted.
        """
        if not where:
            raise ValueError("An unrestricted DELETE is not permitted. Provide a 'where' clause.")

        query = self._build_query(where)
        if self.engine == "elasticsearch":
            response = self.client.delete_by_query(index=index_name, query=query, refresh=True)
        else:
            response = self.client.delete_by_query(
                index=index_name, body={"query": query}, refresh=True
            )
        return response["deleted"]

    def _build_query(self, where: Union[str, dict, None]) -> dict:
        """Convert a ``where`` clause into a query DSL."""
        if not where:
            return {"match_all": {}}
        if isinstance(where, str):
            return {"query_string": {"query": where}}
        if isinstance(where, dict):
            filters = [
                {"terms": {k: list(v)}} if isinstance(v, (list, tuple, set, frozenset)) else {"term": {k: v}}
                for k, v in where.items()
            ]
            return {"bool": {"filter": filters}}
        raise TypeError("The 'where' parameter must be a string, a dictionary, or None.")
