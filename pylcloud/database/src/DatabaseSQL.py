import logging
from typing import Any, Sequence, Optional, Union

from .Database import Database
from pylcloud.logger import _config_logger

try:
    from sqlalchemy import create_engine, MetaData, text, select, insert, update, delete, inspect
    from sqlalchemy.engine import Engine
except ImportError:
    create_engine = MetaData = text = select = insert = update = delete = inspect = None
    Engine = Any


class DatabaseSQL(Database):
    """
    A universal Database connector utilizing SQLAlchemy 2.0 Core.

    Abstracts away SQLAlchemy objects, accepting basic Python types instead. 
    It automatically reflects the database schema upon connection, mapping 
    table names to internal SQLAlchemy Table objects.
    """

    def __init__(
        self, 
        db_url: str, 
        schema: Optional[str] = None, 
        verbose: bool = False, 
        pool_size: int = 5, 
        *args, 
        **kwargs
    ) -> None:
        """
        Initialise the Database connector.

        Parameters
        ----------
        db_url: str
            The connection string. E.g., ``'postgresql+psycopg://user:pass@localhost:5432/db'`` 
            or ``'sqlite:///my_local_db.db'``.
        schema: str, optional
            Target schema to reflect (mainly for PostgreSQL, e.g., 'app_schema'). 
            Defaults to None (public schema).
        verbose: bool, default=False
            If True, SQLAlchemy will echo all generated SQL statements to standard output.
        pool_size: int, default=5
            The number of connections to keep open inside the connection pool. 
            Ignored for SQLite.
        """
        super().__init__(*args, **kwargs)
        if create_engine is None:
            raise ImportError("Missing client library: pip install sqlalchemy")
        self.logger = _config_logger("DatabaseSQL")
        self.db_url = db_url
        self.schema = schema
        self.pool_size = pool_size
        self.engine: Engine = None # type: ignore
        
        self.metadata = MetaData(schema=self.schema)

        self.connect(verbose=verbose)


    def connect(self, verbose: bool = False) -> Engine:
        """
        Create the SQLAlchemy engine and automatically reflect the schema.

        Parameters
        ----------
        verbose: bool, default=False
            Echo SQL outputs.

        Returns
        -------
        Engine
            The active SQLAlchemy connection pool engine.
        """
        if self.engine is not None:
            return self.engine

        engine_kwargs = {"echo": verbose}
        
        if not self.db_url.startswith("sqlite"):
            engine_kwargs["pool_size"] = self.pool_size # type: ignore
            engine_kwargs["pool_pre_ping"] = True

        self.engine = create_engine(self.db_url, **engine_kwargs)
        
        self.metadata.reflect(bind=self.engine)
        self.logger.info(f"Connected and reflected schema. Loaded {len(self.metadata.tables)} tables.")

        return self.engine


    def disconnect(self, *args, **kwargs) -> None:
        """
        Dispose of the connection pool, close all connections, and clear reflected metadata.
        """
        if self.engine:
            self.engine.dispose()
            self.engine = None # type: ignore
            self.metadata.clear()
            self.logger.info("Disconnected from SQL database engine.")


    def describe(self, *args, **kwargs) -> list[str]:
        """
        Provide a high-level description of the database.

        Returns
        -------
        list[str]
            A list of all table names available in the connected database/schema.
        """
        if not self.engine:
            self.connect()
        return [name.split(".")[-1] for name in self.metadata.tables.keys()]


    def _get_table(self, table_name: str) -> Any:
        """Retrieve the SQLAlchemy Table object mapped to the string name."""
        if not self.engine:
            self.connect()

        full_name = f"{self.schema}.{table_name}" if self.schema else table_name
        
        if full_name in self.metadata.tables:
            return self.metadata.tables[full_name]
        elif table_name in self.metadata.tables:
            return self.metadata.tables[table_name]
            
        raise ValueError(f"Table '{table_name}' not found in the database schema.")


    def _build_where(self, table: Any, where: Union[str, dict, None]) -> list:
        """Convert basic Python types into SQLAlchemy WHERE clauses. A list value becomes an ``IN``."""
        if not where:
            return []
        
        if isinstance(where, str):
            return [text(where)]
            
        if isinstance(where, dict):
            clauses = []
            for col_name, val in where.items():
                if col_name not in table.c:
                    raise ValueError(f"Column '{col_name}' does not exist in table '{table.name}'.")
                if isinstance(val, (list, tuple, set, frozenset)):
                    clauses.append(table.c[col_name].in_(list(val)))
                else:
                    clauses.append(table.c[col_name] == val)
            return clauses
            
        raise TypeError("The 'where' parameter must be a string, a dictionary, or None.")


    @staticmethod
    def _split_names(names: Union[str, Sequence[str]]) -> list[str]:
        """A name, a comma separated string of names, or a list of those -> a flat list of names."""
        items = [names] if isinstance(names, str) else list(names)
        return [part.strip() for item in items for part in str(item).split(",") if part.strip()]


    def _build_columns(self, table: Any, columns: Union[str, Sequence[str], None]) -> list:
        """Convert column names into SQLAlchemy columns. None (or empty) selects every column."""
        names = self._split_names(columns) if columns else []
        if not names:
            return list(table.c)

        for name in names:
            if name not in table.c:
                raise ValueError(f"Column '{name}' does not exist in table '{table.name}'.")
        return [table.c[name] for name in names]


    def _build_order_by(self, table: Any, order_by: Union[str, Sequence[str], None]) -> list:
        """
        Convert ``"col"``, ``"col DESC"`` or ``"-col"`` (descending) into SQLAlchemy ordering clauses.
        """
        clauses = []
        for item in self._split_names(order_by) if order_by else []:
            descending = item.startswith("-")
            name = item.lstrip("-").strip()
            parts = name.rsplit(None, 1)
            if len(parts) == 2 and parts[1].upper() in ("ASC", "DESC"):
                name, descending = parts[0], parts[1].upper() == "DESC"

            if name not in table.c:
                raise ValueError(f"Column '{name}' does not exist in table '{table.name}'.")
            clauses.append(table.c[name].desc() if descending else table.c[name].asc())
        return clauses


    def create(
        self, 
        table_name: str, 
        values: Optional[Union[dict, list[dict]]] = None, 
        **kwargs: Any
    ) -> None:
        """
        Insert data into the database.

        Column names can be passed as keyword arguments or as a dictionary/list of dictionaries.

        Parameters
        ----------
        table_name: str
            The name of the target table.
        values: dict or list[dict], optional
            A dictionary or list of dictionaries representing the rows to insert.
        **kwargs
            Column-value pairs to insert a single row.

        Examples
        --------
        >>> db.create(table_name="users", user_email="alice@example.com", is_admin=True)
        >>> db.create("users", values=[{"user_email": "bob@example.com"}, {"user_email": "eve@example.com"}])
        """
        insert_payload = values if values is not None else kwargs
        if not insert_payload:
            self.logger.warning("Create called with no values. Nothing to insert.")
            return

        tbl = self._get_table(table_name)
        stmt = insert(tbl).values(insert_payload)
        
        with self.engine.begin() as conn:
            conn.execute(stmt)


    def read(
        self, 
        table_name: str, 
        where: Union[str, dict, None] = None,
        columns: Union[str, Sequence[str], None] = None,
        order_by: Union[str, Sequence[str], None] = None,
        limit: Optional[int] = None,
        *args,
        **kwargs
    ) -> list[dict[str, Any]]:
        """
        Retrieve records from the database.

        Parameters
        ----------
        table_name: str
            The name of the target table.
        where: str or dict, optional
            Conditions to filter the results.
            - Dict: ``{"status": "DRAFT", "is_admin": True}`` (translates to AND conditions).
              A list value matches any of its items: ``{"status": ["DRAFT", "REVIEW"]}``.
            - Str: Raw SQL fragment like ``"status = 'DRAFT' AND user_id > 5"``.
        columns: str or list[str], optional
            Columns to return (a name, a comma separated string, or a list). Defaults to every column.
        order_by: str or list[str], optional
            Ordering, as ``"col"``, ``"col DESC"`` or ``"-col"`` (descending), or a list of those.
        limit: int, optional
            Maximum number of rows to return.

        Returns
        -------
        list[dict]
            The matching rows as a list of dictionaries (column name -> value).

        Examples
        --------
        >>> db.read("users") # Returns all users
        >>> db.read("users", where={"is_admin": True})
        >>> db.read("analyses", where="analysis_status IN ('DRAFT', 'REVIEW')")
        >>> db.read("messages", where={"conversation_id": cid}, columns="message_id, created_at", order_by="-created_at", limit=1)
        """
        tbl = self._get_table(table_name)
        stmt = select(*self._build_columns(tbl, columns))

        where_clauses = self._build_where(tbl, where)
        if where_clauses:
            stmt = stmt.where(*where_clauses)

        order_clauses = self._build_order_by(tbl, order_by)
        if order_clauses:
            stmt = stmt.order_by(*order_clauses)

        if limit is not None:
            stmt = stmt.limit(limit)

        with self.engine.connect() as conn:
            result = conn.execute(stmt)
            if result.returns_rows:
                return [dict(row._mapping) for row in result]
            return []


    def update(
        self, 
        table_name: str, 
        where: Union[str, dict], 
        values: Optional[dict] = None,
        **kwargs: Any
    ) -> int:
        """
        Update existing records in the database.

        Parameters
        ----------
        table_name: str
            The name of the target table.
        where: str or dict
            Conditions defining which rows to update. Must be provided to prevent blanket updates.
        values: dict, optional
            A dictionary of columns and their new values.
        **kwargs
            Column-value pairs to set.

        Returns
        -------
        int
            The number of rows updated (0 when nothing matched, e.g. a conditional update that lost its race).

        Raises
        ------
        ValueError
            If no 'where' clause is provided.

        Examples
        --------
        >>> db.update("users", where={"user_email": "alice@example.com"}, is_admin=True)
        >>> db.update("analyses", where="analysis_status = 'DRAFT'", values={"analysis_status": "REVIEW"})
        """
        if not where:
            raise ValueError("An unrestricted UPDATE is not permitted. Provide a 'where' clause.")

        update_payload = values if values is not None else kwargs
        if not update_payload:
            self.logger.warning("Update called with no SET values. Nothing to update.")
            return 0

        tbl = self._get_table(table_name)
        stmt = update(tbl).values(**update_payload)

        where_clauses = self._build_where(tbl, where)
        stmt = stmt.where(*where_clauses)

        with self.engine.begin() as conn:
            return conn.execute(stmt).rowcount


    def delete(
        self, 
        table_name: str, 
        where: Union[str, dict], 
        *args,
        **kwargs
    ) -> int:
        """
        Delete matching records from the database.

        Parameters
        ----------
        table_name: str
            The name of the target table.
        where: str or dict
            Conditions defining which rows to delete. Must be provided to prevent blanket deletes.

        Returns
        -------
        int
            The number of rows deleted.

        Raises
        ------
        ValueError
            If no 'where' clause is provided.

        Examples
        --------
        >>> db.delete("users", where={"is_admin": False})
        >>> db.delete("analyses", where="analysis_status = 'ARCHIVED'")
        """
        if not where:
            raise ValueError("An unrestricted DELETE is not permitted. Provide a 'where' clause.")
            
        tbl = self._get_table(table_name)
        stmt = delete(tbl)

        where_clauses = self._build_where(tbl, where)
        stmt = stmt.where(*where_clauses)

        with self.engine.begin() as conn:
            return conn.execute(stmt).rowcount