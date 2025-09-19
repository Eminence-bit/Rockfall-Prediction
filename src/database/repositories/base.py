"""Base repository class with common database operations."""

import logging
from abc import ABC, abstractmethod
from typing import Any, Dict, List, Optional, Union

import asyncpg
from ..connections import get_postgres_connection


logger = logging.getLogger(__name__)


class BaseRepository(ABC):
    """Base repository class with common database operations."""
    
    def __init__(self):
        self.logger = logging.getLogger(self.__class__.__name__)
    
    async def execute_query(
        self, 
        query: str, 
        *args, 
        fetch_one: bool = False,
        fetch_all: bool = False
    ) -> Union[List[asyncpg.Record], asyncpg.Record, None]:
        """Execute a database query with error handling."""
        try:
            async with get_postgres_connection() as connection:
                if fetch_one:
                    return await connection.fetchrow(query, *args)
                elif fetch_all:
                    return await connection.fetch(query, *args)
                else:
                    await connection.execute(query, *args)
                    return None
        except Exception as e:
            self.logger.error(f"Database query failed: {query[:100]}... Error: {e}")
            raise
    
    async def execute_transaction(self, operations: List[tuple]) -> None:
        """Execute multiple operations in a transaction."""
        try:
            async with get_postgres_connection() as connection:
                async with connection.transaction():
                    for query, args in operations:
                        await connection.execute(query, *args)
        except Exception as e:
            self.logger.error(f"Transaction failed: {e}")
            raise
    
    async def insert_record(
        self, 
        table: str, 
        data: Dict[str, Any], 
        returning: Optional[str] = None
    ) -> Optional[Any]:
        """Insert a record and optionally return a field."""
        columns = list(data.keys())
        placeholders = [f"${i+1}" for i in range(len(columns))]
        values = list(data.values())
        
        query = f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({', '.join(placeholders)})"
        if returning:
            query += f" RETURNING {returning}"
            result = await self.execute_query(query, *values, fetch_one=True)
            return result[returning] if result else None
        else:
            await self.execute_query(query, *values)
            return None
    
    async def update_record(
        self, 
        table: str, 
        data: Dict[str, Any], 
        where_clause: str, 
        *where_args
    ) -> None:
        """Update records matching the where clause."""
        set_clauses = [f"{col} = ${i+1}" for i, col in enumerate(data.keys())]
        values = list(data.values())
        
        # Adjust placeholder numbers for where clause
        where_clause_adjusted = where_clause
        for i in range(len(where_args)):
            where_clause_adjusted = where_clause_adjusted.replace(
                f"${i+1}", f"${len(values) + i + 1}"
            )
        
        query = f"UPDATE {table} SET {', '.join(set_clauses)} WHERE {where_clause_adjusted}"
        await self.execute_query(query, *values, *where_args)
    
    async def delete_record(self, table: str, where_clause: str, *where_args) -> None:
        """Delete records matching the where clause."""
        query = f"DELETE FROM {table} WHERE {where_clause}"
        await self.execute_query(query, *where_args)
    
    async def count_records(self, table: str, where_clause: str = "", *where_args) -> int:
        """Count records in a table with optional where clause."""
        query = f"SELECT COUNT(*) as count FROM {table}"
        if where_clause:
            query += f" WHERE {where_clause}"
        
        result = await self.execute_query(query, *where_args, fetch_one=True)
        return result['count'] if result else 0
    
    async def record_exists(self, table: str, where_clause: str, *where_args) -> bool:
        """Check if a record exists."""
        query = f"SELECT 1 FROM {table} WHERE {where_clause} LIMIT 1"
        result = await self.execute_query(query, *where_args, fetch_one=True)
        return result is not None
    
    def _build_where_clause(self, filters: Dict[str, Any]) -> tuple[str, list]:
        """Build WHERE clause from filters dictionary."""
        if not filters:
            return "", []
        
        conditions = []
        values = []
        
        for i, (column, value) in enumerate(filters.items(), 1):
            if value is None:
                conditions.append(f"{column} IS NULL")
            elif isinstance(value, (list, tuple)):
                placeholders = [f"${len(values) + j + 1}" for j in range(len(value))]
                conditions.append(f"{column} IN ({', '.join(placeholders)})")
                values.extend(value)
            else:
                conditions.append(f"{column} = ${len(values) + 1}")
                values.append(value)
        
        where_clause = " AND ".join(conditions)
        return where_clause, values
    
    async def find_records(
        self, 
        table: str, 
        filters: Optional[Dict[str, Any]] = None,
        columns: str = "*",
        order_by: Optional[str] = None,
        limit: Optional[int] = None,
        offset: Optional[int] = None
    ) -> List[asyncpg.Record]:
        """Find records with optional filtering, ordering, and pagination."""
        query = f"SELECT {columns} FROM {table}"
        values = []
        
        if filters:
            where_clause, values = self._build_where_clause(filters)
            query += f" WHERE {where_clause}"
        
        if order_by:
            query += f" ORDER BY {order_by}"
        
        if limit:
            query += f" LIMIT {limit}"
        
        if offset:
            query += f" OFFSET {offset}"
        
        return await self.execute_query(query, *values, fetch_all=True)
    
    async def find_one_record(
        self, 
        table: str, 
        filters: Dict[str, Any],
        columns: str = "*"
    ) -> Optional[asyncpg.Record]:
        """Find a single record by filters."""
        where_clause, values = self._build_where_clause(filters)
        query = f"SELECT {columns} FROM {table} WHERE {where_clause} LIMIT 1"
        return await self.execute_query(query, *values, fetch_one=True)