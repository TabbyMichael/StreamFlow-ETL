#!/usr/bin/env python3
"""
Shared database utilities for the Fintech ETL system
"""

import psycopg2
from typing import Dict, Any, Optional
import logging

logger = logging.getLogger(__name__)

def create_db_connection(db_config: Dict[str, Any]) -> Optional[psycopg2.extensions.connection]:
    """
    Create a database connection with the provided configuration
    
    Args:
        db_config (Dict[str, Any]): Database configuration
        
    Returns:
        Optional[psycopg2.extensions.connection]: Database connection or None if failed
    """
    try:
        conn = psycopg2.connect(**db_config)
        conn.autocommit = False
        logger.info("Connected to PostgreSQL database")
        return conn
    except Exception as e:
        logger.error(f"Failed to connect to database: {e}")
        return None

def execute_query(conn: psycopg2.extensions.connection, query: str, params: Optional[tuple] = None) -> bool:
    """
    Execute a query with error handling
    
    Args:
        conn (psycopg2.extensions.connection): Database connection
        query (str): SQL query to execute
        params (Optional[tuple]): Query parameters
        
    Returns:
        bool: True if successful, False otherwise
    """
    try:
        with conn.cursor() as cur:
            cur.execute(query, params)
        return True
    except Exception as e:
        logger.error(f"Failed to execute query: {e}")
        return False

def execute_query_with_result(conn: psycopg2.extensions.connection, query: str, params: Optional[tuple] = None) -> Optional[list]:
    """
    Execute a query and return results
    
    Args:
        conn (psycopg2.extensions.connection): Database connection
        query (str): SQL query to execute
        params (Optional[tuple]): Query parameters
        
    Returns:
        Optional[list]: Query results or None if failed
    """
    try:
        with conn.cursor() as cur:
            cur.execute(query, params)
            return cur.fetchall()
    except Exception as e:
        logger.error(f"Failed to execute query: {e}")
        return None