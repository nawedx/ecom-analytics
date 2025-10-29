"""
Kafka Consumer

Consumes events from Kafka and writes to ClickHouse in efficient batches.
Implements smart batching based on size and time thresholds.
"""

import json
import signal
import sys
import time
import threading
from datetime import datetime
from typing import List, Dict

from confluent_kafka import Consumer, KafkaError, KafkaException
from prometheus_client import Counter, Histogram, Gauge, start_http_server

from consumer.config import config
from consumer.writer import ClickHouseWriter


# Prometheus metrics
events_consumed = Counter(
    'events_consumed_total',
    'Total number of events consumed from Kafka',
    ['event_type']
)

events_written = Counter(
    'events_written_total',
    'Total number of events written to ClickHouse'
)

consumer_lag = Gauge(
    'consumer_lag',
    'Consumer lag (messages behind)',
    ['partition']
)

batch_size_metric = Histogram(
    'batch_size',
    'Size of batches written to ClickHouse'
)

write_latency = Histogram(
    'write_latency_seconds',
    'ClickHouse write latency in seconds'
)

consumer_errors = Counter(
    'consumer_errors_total',
    'Total number of consumer errors',
    ['error_type']
)


class EventConsumer:
    """High-performance Kafka consumer with batch processing"""
    
    def __init__(self):
        self.running = False
        self.writer = ClickHouseWriter()
        
        # Batch buffer
        self.batch: List[Dict] = []
        self.batch_lock = threading.Lock()
        self.last_flush_time = time.time()
        
        # Statistics
        self.total_consumed = 0
        self.total_written = 0
        self.stats_lock = threading.Lock()
        
        # Kafka consumer configuration
        consumer_config = {
            'bootstrap.servers': config.kafka_bootstrap_servers,
            'group.id': config.kafka_group_id,
            'auto.offset.reset': config.auto_offset_reset,
            'enable.auto.commit': config.enable_auto_commit,
            'max.poll.interval.ms': 300000,  # 5 minutes
            'session.timeout.ms': 45000,
        }
        
        self.consumer = Consumer(consumer_config)
        
        # Subscribe to topic
        self.consumer.subscribe([config.kafka_topic])
        
        # Setup signal handlers
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)
    
    def _signal_handler(self, signum, frame):
        """Handle shutdown signals gracefully"""
        print(f"\n\nReceived signal {signum}. Shutting down gracefully...")
        self.running = False
    
    def _should_flush(self) -> bool:
        """Determine if batch should be flushed"""
        with self.batch_lock:
            # Flush if batch size threshold reached
            if len(self.batch) >= config.batch_size:
                return True
            
            # Flush if time interval elapsed and batch is not empty
            if len(self.batch) > 0:
                elapsed = time.time() - self.last_flush_time
                if elapsed >= config.flush_interval_sec:
                    return True
        
        return False
    
    def _flush_batch(self):
        """Flush current batch to ClickHouse"""
        with self.batch_lock:
            if not self.batch:
                return
            
            batch_to_write = self.batch.copy()
            self.batch.clear()
            self.last_flush_time = time.time()
        
        # Write batch to ClickHouse
        try:
            start_time = time.time()
            written = self.writer.write_batch(batch_to_write)
            
            # Update metrics
            events_written.inc(written)
            batch_size_metric.observe(written)
            write_latency.observe(time.time() - start_time)
            
            with self.stats_lock:
                self.total_written += written
        
        except Exception as e:
            print(f"\n✗ Error writing batch: {e}")
            consumer_errors.labels(error_type='write_failed').inc()
            # Re-add events to batch for retry
            with self.batch_lock:
                self.batch.extend(batch_to_write)
    
    def _update_stats(self):
        """Update and display statistics"""
        while self.running:
            time.sleep(1)
            
            with self.stats_lock:
                # Print stats
                print(
                    f"\r[{datetime.now().strftime('%H:%M:%S')}] "
                    f"Consumed: {self.total_consumed:>10,} | "
                    f"Written: {self.total_written:>10,} | "
                    f"Buffer: {len(self.batch):>5} | "
                    f"Lag: {self.total_consumed - self.total_written:>6}",
                    end='',
                    flush=True
                )
    
    def consume_events(self):
        """Main consumer loop"""
        print("=" * 70)
        print(f"E-Commerce Event Consumer")
        print("=" * 70)
        print(f"Kafka topic: {config.kafka_topic}")
        print(f"Kafka brokers: {config.kafka_bootstrap_servers}")
        print(f"Consumer group: {config.kafka_group_id}")
        print(f"Batch size: {config.batch_size}")
        print(f"Flush interval: {config.flush_interval_sec}s")
        print("=" * 70)
        print("\nStarting event consumption... (Press Ctrl+C to stop)\n")
        
        self.running = True
        
        # Start stats update thread
        stats_thread = threading.Thread(target=self._update_stats, daemon=True)
        stats_thread.start()
        
        # Start periodic flush thread
        flush_thread = threading.Thread(target=self._periodic_flush, daemon=True)
        flush_thread.start()
        
        try:
            while self.running:
                # Poll for messages
                msg = self.consumer.poll(timeout=1.0)
                
                if msg is None:
                    continue
                
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        # End of partition
                        continue
                    else:
                        print(f"\n✗ Kafka error: {msg.error()}")
                        consumer_errors.labels(error_type='kafka_error').inc()
                        continue
                
                # Parse message
                try:
                    event = json.loads(msg.value().decode('utf-8'))
                    event_type = event.get('event_type', 'unknown')
                    
                    # Update metrics
                    events_consumed.labels(event_type=event_type).inc()
                    
                    # Add to batch
                    with self.batch_lock:
                        self.batch.append(event)
                        self.total_consumed += 1
                    
                    # Check if we should flush
                    if self._should_flush():
                        self._flush_batch()
                        # Commit offset after successful flush
                        if not config.enable_auto_commit:
                            self.consumer.commit(asynchronous=False)
                
                except json.JSONDecodeError as e:
                    print(f"\n⚠ Failed to decode message: {e}")
                    consumer_errors.labels(error_type='decode_error').inc()
                except Exception as e:
                    print(f"\n✗ Error processing message: {e}")
                    consumer_errors.labels(error_type='processing_error').inc()
        
        except KafkaException as e:
            print(f"\n\n✗ Kafka exception: {e}")
        except Exception as e:
            print(f"\n\n✗ Fatal error: {e}")
            import traceback
            traceback.print_exc()
        
        finally:
            self._shutdown()
    
    def _periodic_flush(self):
        """Periodically flush batch even if size threshold not reached"""
        while self.running:
            time.sleep(0.1)  # Check every 100ms
            if self._should_flush():
                self._flush_batch()
                # Commit offset after successful flush
                if not config.enable_auto_commit:
                    try:
                        self.consumer.commit(asynchronous=True)
                    except:
                        pass
    
    def _shutdown(self):
        """Graceful shutdown"""
        print("\n\nShutting down...")
        
        # Flush remaining events
        print("Flushing remaining events...")
        self._flush_batch()
        
        # Close consumer
        print("Closing Kafka consumer...")
        self.consumer.close()
        
        # Close writer
        self.writer.close()
        
        print(f"\nFinal statistics:")
        print(f"  Total consumed: {self.total_consumed:,}")
        print(f"  Total written: {self.total_written:,}")
        print("\nShutdown complete.")


def main():
    """Main entry point"""
    # Start Prometheus metrics server
    print(f"Starting Prometheus metrics server on port {config.prometheus_port}...")
    start_http_server(config.prometheus_port)
    print(f"Metrics available at http://localhost:{config.prometheus_port}/metrics\n")
    
    # Create and run consumer
    consumer = EventConsumer()
    consumer.consume_events()


if __name__ == "__main__":
    main()
