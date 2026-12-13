import os, sys
import hashlib
import logging
from typing import Optional, List, Sequence, Union
from datetime import datetime
import uuid
from abc import ABC, abstractmethod



class Database(ABC):
    """
    Abstract class for databases.
    """

    def __init__(self, *args, **kwargs):
        """ 
        Defines common methods for all Database modules.


        """
        super().__init__()

        return None

    @abstractmethod
    def connect(self, *args, **kwargs):
        """ 
        Creates a connector object. Should be a pool for better scalability.
        """
        raise NotImplementedError

    @abstractmethod
    def create(self, *args, **kwargs):
        """
        Injects data into the DB by creating new entry/record/document.
        """
        raise NotImplementedError
    
    @abstractmethod
    def delete(self, *args, **kwargs):
        """
        Deletes matching entries/records/documents from the DB.
        """
        raise NotImplementedError

    @abstractmethod
    def describe(self, *args, **kwargs):
        """
        High level database description.
        """
        raise NotImplementedError

    @abstractmethod
    def disconnect(self, *args, **kwargs):
        """ 
        Should close all opened connection to the DB.
        """
        raise NotImplementedError

    @abstractmethod
    def read(self, *args, **kwargs):
        """
        Retreives matching entries/records/documents from the DB.
        """
        raise NotImplementedError

    @abstractmethod
    def update(self, *args, **kwargs):
        """
        Updates the values of existing records matching the query.
        """
        raise NotImplementedError

    @staticmethod
    def _split_names(names: Union[str, Sequence[str]]) -> list[str]:
        """A name, a comma separated string of names, or a list of those -> a flat list of names."""
        items = [names] if isinstance(names, str) else list(names)
        return [part.strip() for item in items for part in str(item).split(",") if part.strip()]

    def _parse_order_by(
        self, order_by: Union[str, Sequence[str], None]
    ) -> list[tuple[str, bool]]:
        """``"col"``, ``"col DESC"`` or ``"-col"`` -> a list of ``(name, is_descending)``."""
        orders = []
        for item in self._split_names(order_by) if order_by else []:
            descending = item.startswith("-")
            name = item.lstrip("-").strip()
            parts = name.rsplit(None, 1)
            if len(parts) == 2 and parts[1].upper() in ("ASC", "DESC"):
                name, descending = parts[0], parts[1].upper() == "DESC"
            orders.append((name, descending))
        return orders

    def _sort_records(
        self, records: list[dict], order_by: Union[str, Sequence[str], None]
    ) -> list[dict]:
        """Client side ORDER BY, for backends that can't sort. Missing values go last when ascending."""
        for name, descending in reversed(self._parse_order_by(order_by)):
            records = sorted(
                records,
                key=lambda r: (r.get(name) is None, r.get(name)),
                reverse=descending,
            )
        return records

    def _hash_content(
        self, content: str, prefixes: List[str] = [], algo: str = "md5"
    ) -> str:
        """
        Hashes a document content into a unique id of format <prefixes>-<hashed_content>.
        Useful to automatically overwrite a stored document when a document with the same
        timestamp and content is written into Elasticsearch or SQL.

        Parameters
        ----------
        content : str
            The text content to hash.
        prefixes : list[str]
            A list of prefixes (such as metadata, timestamps...) to prefix the hashed content with.
        algo : str, optional
            The hashing algorithm to use. Supported: "md5", "sha1", "sha256", "uuid5".
            Default is "md5".

        Returns
        -------
        hashed_id : str
            The unique hashed ID.

        Examples
        --------
        >>> print(_hash_content("Message from Caroline: Merry Christmas!", ["2024/12/25", "103010"], algo="md5"))
        '2024/12/25-103010-4432e1c6d1c4f0db2f157d501ae242a7'
        >>> print(_hash_content("Message from Caroline: Merry Christmas!", ["2024/12/25", "103010"], algo="sha256"))
        '2024/12/25-103010-84f6b29a7fa3e11e5f0b0f5d63c024c97b51a9c5f457d07d41b58738e2e0d7f4'
        >>> print(_hash_content("Message from Caroline: Merry Christmas!", ["2024/12/25", "103010"], algo="uuid5"))
        '2024/12/25-103010-4b28f4a0-6bcf-55cc-95b3-2e3d5a64f155'
        """
        base = "-".join(prefixes) + "-" + content

        if algo == "md5":
            digest = hashlib.md5(base.encode()).hexdigest()
        elif algo == "sha1":
            digest = hashlib.sha1(base.encode()).hexdigest()
        elif algo == "sha256":
            digest = hashlib.sha256(base.encode()).hexdigest()
        elif algo == "uuid5":
            digest = str(uuid.uuid5(uuid.NAMESPACE_DNS, base))
        else:
            raise ValueError(f"Unsupported algo: {algo}")

        return f"{'-'.join(prefixes)}-{digest}"
