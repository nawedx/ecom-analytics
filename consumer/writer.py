"""
ClickHouse Writer

Handles batch writing of events to ClickHouse with retries and connection pooling.
"""

import time
from typing import List, Dict
from datetime import datetime, timezone
import clickhouse_connect
from clickhouse_connect.driver.client import Client

from consumer.config import config


class ClickHouseWriter:
    """Efficient batch writer for ClickHouse"""
    
    def __init__(self):
        self.client: Client = None
        self._connect()
    
    def _connect(self):
        """Establish connection to ClickHouse"""
        try:
            self.client = clickhouse_connect.get_client(
                host=config.clickhouse_host,
                port=config.clickhouse_port,
                username=config.clickhouse_user,
                password=config.clickhouse_password,
                database=config.clickhouse_database,
                connect_timeout=10,
                send_receive_timeout=30,
            )
            print(f"✓ Connected to ClickHouse at {config.clickhouse_host}:{config.clickhouse_port}")
        except Exception as e:
            print(f"✗ Failed to connect to ClickHouse: {e}")
            raise
    
    def write_batch(self, events: List[Dict]) -> int:
        """
        Write a batch of events to ClickHouse
        
        Args:
            events: List of event dictionaries
            
        Returns:
            Number of events written
        """
        if not events:
            return 0
        
        # Transform events into rows for batch insert
        rows = []
        for event in events:
            row = [
                self._parse_datetime(event.get('event_time')),
                event.get('event_type', 'unknown'),
                event.get('user_id', 0),
                event.get('session_id', ''),
                event.get('product_id', 0),
                event.get('product_name', ''),
                event.get('product_price', 0.0),
                event.get('category', ''),
                event.get('quantity', 1),
                event.get('revenue', 0.0),
            ]
            rows.append(row)
        
        # Column names (must match ClickHouse table schema)
        columns = [
            'event_time',
            'event_type',
            'user_id',
            'session_id',
            'product_id',
            'product_name',
            'product_price',
            'category',
            'quantity',
            'revenue',
        ]
        
        # Retry logic for transient errors
        for attempt in range(config.max_retries):
            try:
                self.client.insert(
                    table='analytics.events',
                    data=rows,
                    column_names=columns
                )
                return len(events)
            
            except Exception as e:
                if attempt < config.max_retries - 1:
                    wait_time = (config.retry_backoff_ms * (attempt + 1)) / 1000
                    print(f"\n⚠ Write failed (attempt {attempt + 1}/{config.max_retries}): {e}")
                    print(f"  Retrying in {wait_time}s...")
                    time.sleep(wait_time)
                else:
                    print(f"\n✗ Failed to write batch after {config.max_retries} attempts: {e}")
                    raise
        
        return 0
    
    def _parse_datetime(self, dt_str: str) -> datetime:
        """Parse ISO datetime string to UTC datetime"""
        if not dt_str:
            return datetime.now(timezone.utc).replace(tzinfo=None)

        try:
            # Remove 'Z' suffix if present and parse as UTC
            if dt_str.endswith('Z'):
                dt_str = dt_str[:-1]
            # Parse and ensure it's treated as UTC (remove tzinfo for ClickHouse)
            return datetime.fromisoformat(dt_str)
        except:
            return datetime.now(timezone.utc).replace(tzinfo=None)
    
    def get_table_count(self, table: str = 'analytics.events') -> int:
        """Get total row count from table"""
        try:
            result = self.client.query(f"SELECT count() FROM {table}")
            return result.first_row[0] if result.first_row else 0
        except:
            return 0
    
    def close(self):
        """Close ClickHouse connection"""
        if self.client:
            self.client.close()
            print("\n✓ ClickHouse connection closed")


if __name__ == "__main__":
    # Test the writer
    writer = ClickHouseWriter()
    
    # Test with a sample event
    test_event = {
        'event_time': datetime.now(timezone.utc).isoformat().replace('+00:00', 'Z'),
        'event_type': 'purchase',
        'user_id': 12345,
        'session_id': 'test-session',
        'product_id': 999,
        'product_name': 'Test Product',
        'product_price': 99.99,
        'category': 'Test',
        'quantity': 1,
        'revenue': 99.99
    }
    
    print(f"\nWriting test event...")
    written = writer.write_batch([test_event])
    print(f"✓ Wrote {written} event(s)")
    
    print(f"\nTotal events in table: {writer.get_table_count():,}")
    
    writer.close()
