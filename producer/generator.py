"""
E-Commerce Event Generator

Generates realistic e-commerce events with Faker library.
Supports: page_view, product_view, add_to_cart, purchase
"""

import random
import time
import uuid
from datetime import datetime, timezone
from typing import Dict, List
from faker import Faker

from producer.config import config


class EventGenerator:
    """Generates realistic e-commerce events"""
    
    def __init__(self):
        self.fake = Faker()

        # Pre-generate data pools for performance (order matters!)
        self.categories = self._generate_categories()
        self.users = self._generate_users()
        self.products = self._generate_products()
        
        # Session management
        self.active_sessions: Dict[int, str] = {}
        
        # Event type distribution
        self.event_types = [
            ('page_view', config.page_view_pct),
            ('product_view', config.product_view_pct),
            ('add_to_cart', config.add_to_cart_pct),
            ('purchase', config.purchase_pct)
        ]
    
    def _generate_categories(self) -> List[str]:
        """Generate product categories"""
        return [
            "Electronics", "Clothing", "Home & Kitchen", "Books",
            "Sports & Outdoors", "Toys & Games", "Beauty & Personal Care",
            "Automotive", "Health & Household", "Pet Supplies",
            "Tools & Home Improvement", "Grocery", "Jewelry",
            "Office Products", "Musical Instruments", "Garden & Outdoor",
            "Baby", "Movies & TV", "Video Games", "Handmade"
        ][:config.num_categories]
    
    def _generate_users(self) -> List[int]:
        """Generate user IDs"""
        return list(range(1, config.num_users + 1))
    
    def _generate_products(self) -> List[Dict]:
        """Generate product catalog"""
        products = []
        for i in range(1, config.num_products + 1):
            category = random.choice(self.categories)
            products.append({
                'product_id': i,
                'product_name': self._generate_product_name(category),
                'category': category,
                'price': round(random.uniform(5.99, 999.99), 2)
            })
        return products
    
    def _generate_product_name(self, category: str) -> str:
        """Generate realistic product names based on category"""
        adjectives = ["Premium", "Deluxe", "Professional", "Classic", "Modern", "Ultra"]
        
        category_items = {
            "Electronics": ["Laptop", "Smartphone", "Tablet", "Headphones", "Monitor"],
            "Clothing": ["Shirt", "Jeans", "Jacket", "Dress", "Sweater"],
            "Home & Kitchen": ["Blender", "Coffee Maker", "Pan Set", "Knife Set"],
            "Books": ["Novel", "Cookbook", "Biography", "Guide", "Textbook"],
            "Sports & Outdoors": ["Yoga Mat", "Dumbbells", "Tent", "Backpack"],
        }
        
        items = category_items.get(category, ["Product", "Item", "Gadget"])
        return f"{random.choice(adjectives)} {random.choice(items)}"
    
    def _get_or_create_session(self, user_id: int) -> str:
        """Get existing session or create new one"""
        # 20% chance to start a new session
        if user_id not in self.active_sessions or random.random() < 0.2:
            self.active_sessions[user_id] = str(uuid.uuid4())
        
        return self.active_sessions[user_id]
    
    def _select_event_type(self) -> str:
        """Select event type based on configured distribution"""
        rand = random.random()
        cumulative = 0.0
        
        for event_type, probability in self.event_types:
            cumulative += probability
            if rand <= cumulative:
                return event_type
        
        return 'page_view'  # Fallback
    
    def generate_event(self) -> Dict:
        """Generate a single e-commerce event"""
        event_type = self._select_event_type()
        user_id = random.choice(self.users)
        session_id = self._get_or_create_session(user_id)
        
        # Base event
        event = {
            'event_time': datetime.now(timezone.utc).isoformat().replace('+00:00', 'Z'),
            'event_type': event_type,
            'user_id': user_id,
            'session_id': session_id,
        }
        
        # Add product information for product-related events
        if event_type in ('product_view', 'add_to_cart', 'purchase'):
            product = random.choice(self.products)
            event['product_id'] = product['product_id']
            event['product_name'] = product['product_name']
            event['product_price'] = product['price']
            event['category'] = product['category']
            
            # Add quantity for cart/purchase events
            if event_type in ('add_to_cart', 'purchase'):
                event['quantity'] = random.randint(1, 3)
            
            # Add revenue for purchase events
            if event_type == 'purchase':
                event['revenue'] = round(
                    product['price'] * event.get('quantity', 1),
                    2
                )
        
        return event
    
    def generate_batch(self, batch_size: int) -> List[Dict]:
        """Generate a batch of events"""
        return [self.generate_event() for _ in range(batch_size)]


if __name__ == "__main__":
    # Test the generator
    generator = EventGenerator()
    
    print("Generated sample events:\n")
    for i in range(5):
        event = generator.generate_event()
        print(f"{i+1}. {event}")
