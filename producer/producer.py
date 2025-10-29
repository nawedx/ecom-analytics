"""
Kafka Event Producer

Produces e-commerce events to Kafka at configurable rates (default: 5000 events/sec).
Includes batching, compression, and Prometheus metrics.
"""

import json
import signal
import sys
import time
import threading
from datetime import datetime
from typing import Optional

from confluent_kafka import Producer
from prometheus_client import Counter, Histogram, Gauge, start_http_server

from producer.config import config
from producer.generator import EventGenerator


# Prometheus metrics
events_produced = Counter(
    'events_produced_total',
    'Total number of events produced',
    ['event_type']
)

producer_latency = Histogram(
    'producer_latency_seconds',
    'Kafka producer latency in seconds'
)

producer_errors = Counter(
    'producer_errors_total',
    'Total number of producer errors',
    ['error_type']
)

events_per_second = Gauge(
    'events_per_second',
    'Current events per second rate'
)

kafka_queue_size = Gauge(
    'kafka_queue_size',
    'Number of messages in Kafka producer queue'
)


class EventProducer:
    """High-performance Kafka event producer"""
    
    def __init__(self):
        self.generator = EventGenerator()
        self.running = False
        self.stats_lock = threading.Lock()
        
        # Statistics
        self.total_events = 0
        self.events_last_second = 0
        self.last_stats_time = time.time()
        
        # Kafka producer configuration
        self.producer_config = {
            'bootstrap.servers': config.kafka_bootstrap_servers,
            'compression.type': config.compression_type,
            'linger.ms': config.linger_ms,
            'batch.size': config.batch_size * 1000,  # Convert to bytes
            'acks': config.acks,
            'max.in.flight.requests.per.connection': 5,
            'enable.idempotence': True,
        }
        
        self.producer = Producer(self.producer_config)
        
        # Setup signal handlers for graceful shutdown
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)
    
    def _signal_handler(self, signum, frame):
        """Handle shutdown signals gracefully"""
        print(f"\n\nReceived signal {signum}. Shutting down gracefully...")
        self.running = False
    
    def _delivery_callback(self, err, msg):
        """Callback for message delivery reports"""
        if err:
            print(f"ERROR: Message delivery failed: {err}")
            producer_errors.labels(error_type='delivery_failed').inc()
        else:
            # Update metrics
            with self.stats_lock:
                self.total_events += 1
                self.events_last_second += 1
    
    def _update_stats(self):
        """Update and display statistics"""
        while self.running:
            time.sleep(1)
            
            with self.stats_lock:
                current_time = time.time()
                elapsed = current_time - self.last_stats_time
                
                if elapsed >= 1.0:
                    # Calculate current rate
                    current_rate = self.events_last_second / elapsed
                    events_per_second.set(current_rate)
                    
                    # Update Kafka queue size
                    queue_len = len(self.producer)
                    kafka_queue_size.set(queue_len)
                    
                    # Print stats
                    print(
                        f"\r[{datetime.now().strftime('%H:%M:%S')}] "
                        f"Rate: {current_rate:>7.1f} events/sec | "
                        f"Total: {self.total_events:>10,} | "
                        f"Queue: {queue_len:>5}",
                        end='',
                        flush=True
                    )
                    
                    # Reset counters
                    self.events_last_second = 0
                    self.last_stats_time = current_time
    
    def produce_events(self):
        """Main producer loop with rate limiting"""
        print("=" * 70)
        print(f"E-Commerce Event Producer")
        print("=" * 70)
        print(f"Target rate: {config.events_per_second:,} events/sec")
        print(f"Kafka topic: {config.kafka_topic}")
        print(f"Kafka brokers: {config.kafka_bootstrap_servers}")
        print(f"Compression: {config.compression_type}")
        print(f"Batch size: {config.batch_size}")
        print("=" * 70)
        print("\nStarting event production... (Press Ctrl+C to stop)\n")
        
        self.running = True
        
        # Start stats update thread
        stats_thread = threading.Thread(target=self._update_stats, daemon=True)
        stats_thread.start()
        
        # Rate limiting variables
        target_rate = config.events_per_second
        interval = 1.0 / target_rate  # Time between events
        next_send_time = time.time()
        
        try:
            while self.running:
                # Generate and send event
                event = self.generator.generate_event()
                event_type = event.get('event_type', 'unknown')
                
                # Serialize event
                event_data = json.dumps(event).encode('utf-8')
                
                # Send to Kafka
                start_time = time.time()
                try:
                    self.producer.produce(
                        topic=config.kafka_topic,
                        value=event_data,
                        callback=self._delivery_callback
                    )
                    
                    # Update metrics
                    events_produced.labels(event_type=event_type).inc()
                    producer_latency.observe(time.time() - start_time)
                    
                except BufferError:
                    # Queue is full, wait for space
                    producer_errors.labels(error_type='buffer_full').inc()
                    self.producer.poll(0.1)
                    continue
                except Exception as e:
                    print(f"\nERROR producing event: {e}")
                    producer_errors.labels(error_type='unknown').inc()
                
                # Poll for delivery reports (non-blocking)
                self.producer.poll(0)
                
                # Rate limiting - sleep until next event time
                next_send_time += interval
                sleep_time = next_send_time - time.time()
                if sleep_time > 0:
                    time.sleep(sleep_time)
                else:
                    # We're falling behind, adjust next send time
                    next_send_time = time.time()
        
        except Exception as e:
            print(f"\n\nFATAL ERROR: {e}")
            import traceback
            traceback.print_exc()
        
        finally:
            self._shutdown()
    
    def _shutdown(self):
        """Graceful shutdown"""
        print("\n\nShutting down...")
        print("Flushing remaining messages...")
        
        # Wait for all messages to be delivered
        remaining = self.producer.flush(timeout=30)
        
        if remaining > 0:
            print(f"WARNING: {remaining} messages were not delivered")
        
        print(f"\nFinal statistics:")
        print(f"  Total events produced: {self.total_events:,}")
        print(f"  Average rate: {self.total_events / (time.time() - self.last_stats_time):.1f} events/sec")
        print("\nShutdown complete.")


def main():
    """Main entry point"""
    # Start Prometheus metrics server
    print(f"Starting Prometheus metrics server on port {config.prometheus_port}...")
    start_http_server(config.prometheus_port)
    print(f"Metrics available at http://localhost:{config.prometheus_port}/metrics\n")
    
    # Create and run producer
    producer = EventProducer()
    producer.produce_events()


if __name__ == "__main__":
    main()
