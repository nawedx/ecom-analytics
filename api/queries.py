"""
ClickHouse Query Functions

Optimized queries for real-time analytics dashboards.
"""

from typing import Dict, List, Optional
from datetime import datetime, timedelta
import clickhouse_connect
from clickhouse_connect.driver.client import Client

from api.config import config


class AnalyticsQueries:
    """ClickHouse query executor for analytics"""
    
    def __init__(self):
        self.client: Client = None
        self._connect()
    
    def _connect(self):
        """Establish connection to ClickHouse"""
        self.client = clickhouse_connect.get_client(
            host=config.clickhouse_host,
            port=config.clickhouse_port,
            username=config.clickhouse_user,
            password=config.clickhouse_password,
            database=config.clickhouse_database,
        )
    
    def get_realtime_summary(self, minutes: int = 5) -> Dict:
        """
        Get real-time summary for last N minutes
        
        Args:
            minutes: Number of minutes to look back
            
        Returns:
            Dictionary with real-time metrics
        """
        query = f"""
        SELECT
            '{minutes}min' as time_window,
            count() as total_events,
            if(count() > 0, count() / ({minutes} * 60), 0) as events_per_second,
            uniq(user_id) as unique_users,
            uniq(session_id) as unique_sessions,
            countIf(event_type = 'page_view') as page_views,
            countIf(event_type = 'product_view') as product_views,
            countIf(event_type = 'add_to_cart') as add_to_carts,
            countIf(event_type = 'purchase') as purchases,
            ifNull(sum(revenue), 0) as total_revenue,
            ifNull(avg(product_price), 0) as avg_product_price
        FROM analytics.events
        WHERE event_time >= now() - INTERVAL {minutes} MINUTE
        """

        result = self.client.query(query)
        if result.first_row:
            row = result.first_row
            # Handle potential NaN values
            import math
            return {
                'time_window': row[0],
                'total_events': row[1],
                'events_per_second': round(float(row[2]), 2) if not (isinstance(row[2], float) and math.isnan(row[2])) else 0.0,
                'unique_users': row[3],
                'unique_sessions': row[4],
                'by_type': {
                    'page_view': row[5],
                    'product_view': row[6],
                    'add_to_cart': row[7],
                    'purchase': row[8]
                },
                'total_revenue': round(float(row[9]), 2) if not (isinstance(row[9], float) and math.isnan(row[9])) else 0.0,
                'avg_product_price': round(float(row[10]), 2) if not (isinstance(row[10], float) and math.isnan(row[10])) else 0.0,
                'query_time': datetime.now().isoformat()
            }
        return {}
    
    def get_overall_summary(self) -> Dict:
        """
        Get overall summary statistics
        
        Returns:
            Dictionary with overall metrics
        """
        query = """
        SELECT
            count() as total_events,
            uniq(user_id) as total_users,
            uniq(session_id) as total_sessions,
            countIf(event_type = 'purchase') as total_purchases,
            ifNull(sum(revenue), 0) as total_revenue,
            min(event_time) as first_event_time,
            max(event_time) as last_event_time
        FROM analytics.events
        """

        result = self.client.query(query)
        if result.first_row:
            row = result.first_row
            import math
            revenue = row[4] if not (isinstance(row[4], float) and math.isnan(row[4])) else 0
            return {
                'total_events': row[0],
                'total_users': row[1],
                'total_sessions': row[2],
                'total_purchases': row[3],
                'total_revenue': round(float(revenue), 2) if revenue else 0.0,
                'first_event_time': row[5].isoformat() if row[5] else None,
                'last_event_time': row[6].isoformat() if row[6] else None,
                'query_time': datetime.now().isoformat()
            }
        return {}
    
    def get_top_products(self, limit: int = 10, hours: int = 1) -> List[Dict]:
        """
        Get top products by various metrics
        
        Args:
            limit: Number of products to return
            hours: Number of hours to look back
            
        Returns:
            List of top products with metrics
        """
        query = f"""
        SELECT
            product_id,
            any(product_name) as product_name,
            any(category) as category,
            countIf(event_type = 'product_view') as views,
            countIf(event_type = 'add_to_cart') as cart_adds,
            countIf(event_type = 'purchase') as purchases,
            sumIf(revenue, event_type = 'purchase') as revenue,
            uniqIf(user_id, event_type = 'product_view') as unique_viewers
        FROM analytics.events
        WHERE event_time >= now() - INTERVAL {hours} HOUR
          AND product_id > 0
        GROUP BY product_id
        ORDER BY purchases DESC, revenue DESC
        LIMIT {limit}
        """
        
        result = self.client.query(query)
        products = []
        
        for row in result.result_rows:
            products.append({
                'product_id': row[0],
                'product_name': row[1],
                'category': row[2],
                'views': row[3],
                'cart_adds': row[4],
                'purchases': row[5],
                'revenue': round(row[6], 2) if row[6] else 0,
                'unique_viewers': row[7],
                'conversion_rate': round((row[5] / row[3] * 100) if row[3] > 0 else 0, 2)
            })
        
        return products
    
    def get_category_performance(self, hours: int = 1) -> List[Dict]:
        """
        Get performance metrics by category
        
        Args:
            hours: Number of hours to look back
            
        Returns:
            List of categories with metrics
        """
        query = f"""
        SELECT
            category,
            count() as total_events,
            countIf(event_type = 'product_view') as views,
            countIf(event_type = 'add_to_cart') as cart_adds,
            countIf(event_type = 'purchase') as purchases,
            sum(revenue) as total_revenue,
            avg(product_price) as avg_price,
            uniq(user_id) as unique_users
        FROM analytics.events
        WHERE event_time >= now() - INTERVAL {hours} HOUR
          AND category != ''
        GROUP BY category
        ORDER BY total_revenue DESC
        """
        
        result = self.client.query(query)
        categories = []
        
        for row in result.result_rows:
            categories.append({
                'category': row[0],
                'total_events': row[1],
                'views': row[2],
                'cart_adds': row[3],
                'purchases': row[4],
                'total_revenue': round(row[5], 2) if row[5] else 0,
                'avg_price': round(row[6], 2) if row[6] else 0,
                'unique_users': row[7]
            })
        
        return categories
    
    def get_events_count(self) -> Dict:
        """
        Get total event count
        
        Returns:
            Dictionary with event count
        """
        query = "SELECT count() FROM analytics.events"
        result = self.client.query(query)
        
        return {
            'total_events': result.first_row[0] if result.first_row else 0,
            'query_time': datetime.now().isoformat()
        }
    
    def get_events_by_type(self, hours: int = 24) -> List[Dict]:
        """
        Get event counts grouped by type
        
        Args:
            hours: Number of hours to look back
            
        Returns:
            List of event types with counts
        """
        query = f"""
        SELECT
            event_type,
            count() as count,
            uniq(user_id) as unique_users,
            uniq(session_id) as unique_sessions
        FROM analytics.events
        WHERE event_time >= now() - INTERVAL {hours} HOUR
        GROUP BY event_type
        ORDER BY count DESC
        """
        
        result = self.client.query(query)
        event_types = []
        
        for row in result.result_rows:
            event_types.append({
                'event_type': row[0],
                'count': row[1],
                'unique_users': row[2],
                'unique_sessions': row[3]
            })
        
        return event_types
    
    def close(self):
        """Close ClickHouse connection"""
        if self.client:
            self.client.close()
