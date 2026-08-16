from importlib import import_module
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .src.search.DatabaseSearchElasticsearch import DatabaseSearchElasticsearch
    from .src.search.DatabaseSearchOpensearch import DatabaseSearchOpensearch
    from .src.search.DatabaseSearchS3Vector import DatabaseSearchS3Vector
    from .src.document.DatabaseDocumentMongoDB import DatabaseDocumentMongoDB
    from .src.relational.DatabaseRelationalMySQL import DatabaseRelationalMySQL
    from .src.relational.DatabaseRelationalSQLite import DatabaseRelationalSQLite
    from .src.relational.DatabaseRelationalPostgreSQL import DatabaseRelationalPostgreSQL
    from .src.graph.DatabaseGraphJenafuseki import DatabaseGraphJenafuseki
    from .src.graph.DatabaseGraphNeo4j import DatabaseGraphNeo4j
    from .src.graph.DatabaseGraphLocal import DatabaseGraphLocal

_LAZY_IMPORTS = {
    "DatabaseSearchElasticsearch": ".src.search.DatabaseSearchElasticsearch",
    "DatabaseSearchOpensearch": ".src.search.DatabaseSearchOpensearch",
    "DatabaseSearchS3Vector": ".src.search.DatabaseSearchS3Vector",
    "DatabaseDocumentMongoDB": ".src.document.DatabaseDocumentMongoDB",
    "DatabaseRelationalMySQL": ".src.relational.DatabaseRelationalMySQL",
    "DatabaseRelationalSQLite": ".src.relational.DatabaseRelationalSQLite",
    "DatabaseRelationalPostgreSQL": ".src.relational.DatabaseRelationalPostgreSQL",
    "DatabaseGraphJenafuseki": ".src.graph.DatabaseGraphJenafuseki",
    "DatabaseGraphNeo4j": ".src.graph.DatabaseGraphNeo4j",
    "DatabaseGraphLocal": ".src.graph.DatabaseGraphLocal",
}

_EXTRAS = {
    "DatabaseRelationalMySQL": "mysql",
    "DatabaseRelationalPostgreSQL": "postgres",
    "DatabaseSearchElasticsearch": "elasticsearch",
    "DatabaseSearchOpensearch": "opensearch",
    "DatabaseSearchS3Vector": "storage",
}

__all__ = list(_LAZY_IMPORTS)


def __getattr__(name):
    module_path = _LAZY_IMPORTS.get(name)
    if module_path is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    try:
        module = import_module(module_path, __name__)
    except ImportError as e:
        extra = _EXTRAS.get(name)
        if extra is None:
            raise
        raise ImportError(
            f"{name} requires the '{extra}' extra: pip install pylcloud[{extra}]"
        ) from e
    value = getattr(module, name)
    globals()[name] = value
    return value


def __dir__():
    return sorted(set(globals()) | set(__all__))
