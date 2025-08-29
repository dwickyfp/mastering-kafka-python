"""
Main Application Module

This module serves as the entry point for the Kafka Python application,
demonstrating all the implemented features including connection management,
topic operations, message production, and consumption.
"""

import time
import signal
import sys
from typing import Dict, Any

from src.config import get_kafka_config, get_app_config
from src.services import (
    KafkaConnectionService,
    TopicManagementService,
    KafkaProducerService,
    KafkaConsumerService,
)
from src.utils import get_logger


class KafkaApplication:
    """
    Main Kafka application class that orchestrates all services.
    
    This class demonstrates the complete workflow of connecting to Kafka,
    managing topics, producing messages, and consuming messages using
    clean architecture principles.
    """
    
    def __init__(self) -> None:
        """Initialize the Kafka application."""
        self._logger = get_logger()
        self._kafka_config = get_kafka_config()
        self._app_config = get_app_config()
        
        # Initialize services
        self._connection_service = KafkaConnectionService(self._kafka_config)
        self._topic_service: TopicManagementService = None
        self._producer_service = KafkaProducerService(self._kafka_config)
        self._consumer_service = KafkaConsumerService(self._kafka_config)
        
        # Application state
        self._running = False
        
        # Setup signal handlers for graceful shutdown
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)
    
    def _signal_handler(self, signum: int, frame) -> None:
        """Handle shutdown signals gracefully."""
        self._logger.info(f"Received signal {signum}, shutting down gracefully...")
        self._running = False
    
    def initialize(self) -> bool:
        """
        Initialize all application services.
        
        Returns:
            True if initialization successful, False otherwise
        """
        try:
            self._logger.info(f"Initializing {self._app_config.name} v{self._app_config.version}")
            
            # 1. Establish connection to Kafka
            if not self._connection_service.connect():
                self._logger.error("Failed to connect to Kafka brokers")
                return False
            
            # 2. Initialize topic management service
            admin_client = self._connection_service.get_admin_client()
            if admin_client is None:
                self._logger.error("Failed to get admin client")
                return False
            
            self._topic_service = TopicManagementService(admin_client, self._kafka_config)
            
            # 3. Initialize producer service
            if not self._producer_service.initialize():
                self._logger.error("Failed to initialize producer service")
                return False
            
            # 4. Initialize consumer service
            if not self._consumer_service.initialize():
                self._logger.error("Failed to initialize consumer service")
                return False
            
            self._logger.info("All services initialized successfully")
            return True
            
        except Exception as e:
            self._logger.error(f"Initialization failed: {str(e)}")
            return False
    
    def demonstrate_connection_features(self) -> None:
        """Demonstrate connection management features."""
        self._logger.info("=== Demonstrating Connection Features ===")
        
        # Check connection status
        status = self._connection_service.check_connection_status()
        self._logger.info(f"Connection status: {'Connected' if status else 'Disconnected'}")
        
        # Get cluster metadata
        metadata = self._connection_service.get_cluster_metadata()
        if metadata:
            self._logger.info(f"Cluster ID: {metadata.get('cluster_id', 'Unknown')}")
            self._logger.info(f"Available brokers: {len(metadata.get('brokers', {}))}")
            self._logger.info(f"Existing topics: {len(metadata.get('topics', []))}")
        
        # Get broker list
        brokers = self._connection_service.get_broker_list()
        if brokers:
            self._logger.info(f"Broker addresses: {', '.join(brokers)}")
    
    def demonstrate_topic_features(self) -> None:
        """Demonstrate topic management features."""
        self._logger.info("=== Demonstrating Topic Management Features ===")
        
        test_topic = "kafka-python-test-topic"
        
        # Create a test topic
        self._logger.info(f"Creating topic: {test_topic}")
        success = self._topic_service.create_topic(
            topic_name=test_topic,
            num_partitions=3,
            replication_factor=1,
            config={"retention.ms": "86400000"}  # 1 day retention
        )
        
        if success:
            self._logger.info(f"Topic '{test_topic}' created successfully")
            
            # Get topic metadata
            metadata = self._topic_service.get_topic_metadata(test_topic)
            if metadata:
                self._logger.info(f"Topic metadata: {metadata}")
            
            # Get topic configuration
            config = self._topic_service.get_topic_config(test_topic)
            if config:
                self._logger.info(f"Topic has {len(config)} configuration parameters")
        
        # List all topics
        topics = self._topic_service.list_topics()
        self._logger.info(f"Total topics in cluster: {len(topics)}")
    
    def demonstrate_producer_features(self) -> None:
        """Demonstrate message production features."""
        self._logger.info("=== Demonstrating Producer Features ===")
        
        test_topic = "kafka-python-test-topic"
        
        # Ensure topic exists
        if not self._topic_service.topic_exists(test_topic):
            self._topic_service.create_topic(test_topic)
        
        # Send various types of messages
        messages = [
            {"type": "user_signup", "user_id": 12345, "timestamp": time.time()},
            {"type": "order_placed", "order_id": "ORD-001", "amount": 99.99},
            {"type": "payment_processed", "payment_id": "PAY-001", "status": "success"},
            "Simple string message",
            {"type": "complex_data", "nested": {"field1": "value1", "field2": [1, 2, 3]}}
        ]
        
        for i, message in enumerate(messages):
            success = self._producer_service.send_message(
                topic=test_topic,
                message=message,
                key=f"key-{i}",
                headers={"message_type": "demo", "sequence": str(i)}
            )
            
            if success:
                self._logger.info(f"Message {i+1} sent successfully")
            else:
                self._logger.error(f"Failed to send message {i+1}")
            
            time.sleep(0.1)  # Small delay between messages
        
        # Flush producer to ensure all messages are sent
        remaining = self._producer_service.flush()
        self._logger.info(f"Producer flush completed, {remaining} messages remaining in queue")
    
    def demonstrate_consumer_features(self) -> None:
        """Demonstrate message consumption features."""
        self._logger.info("=== Demonstrating Consumer Features ===")
        
        test_topic = "kafka-python-test-topic"
        
        # Ensure topic exists and has messages
        if not self._topic_service.topic_exists(test_topic):
            self._logger.info("Test topic doesn't exist, creating and sending test messages...")
            self._topic_service.create_topic(test_topic)
            self.demonstrate_producer_features()
        
        # Subscribe to the test topic
        if not self._consumer_service.subscribe([test_topic]):
            self._logger.error("Failed to subscribe to topics")
            return
        
        # Define message handler
        def message_handler(message: Dict[str, Any]) -> bool:
            """Handle consumed messages."""
            metadata = message.get('_kafka_metadata', {})
            self._logger.info(
                f"Consumed message from topic '{metadata.get('topic')}' "
                f"partition {metadata.get('partition')} offset {metadata.get('offset')}"
            )
            
            # Remove metadata for cleaner logging
            message_copy = {k: v for k, v in message.items() if k != '_kafka_metadata'}
            self._logger.info(f"Message content: {message_copy}")
            
            return True  # Indicate successful processing
        
        # Consume messages with a limit
        self._logger.info("Starting message consumption (max 10 messages)...")
        self._consumer_service.consume_messages(
            message_handler=message_handler,
            max_messages=10,
            timeout=2.0
        )
        
        # Get consumer group metadata
        group_metadata = self._consumer_service.get_consumer_group_metadata()
        if group_metadata:
            self._logger.info(f"Consumer group metadata: {group_metadata}")
    
    def demonstrate_offset_management(self) -> None:
        """Demonstrate offset commit management."""
        self._logger.info("=== Demonstrating Offset Management ===")
        
        # Manual offset commits are handled automatically in the consumer
        # when auto-commit is disabled and message processing succeeds
        
        # Demonstrate synchronous offset commit
        if self._consumer_service.commit_offset_sync():
            self._logger.info("Synchronous offset commit successful")
        
        # Demonstrate asynchronous offset commit
        self._consumer_service.commit_offset_async()
        self._logger.info("Asynchronous offset commit initiated")
    
    def run_demo(self) -> None:
        """Run a complete demonstration of all features."""
        try:
            self._logger.info("Starting Kafka Python application demo...")
            self._running = True
            
            # Demonstrate all features
            self.demonstrate_connection_features()
            time.sleep(1)
            
            self.demonstrate_topic_features()
            time.sleep(1)
            
            self.demonstrate_producer_features()
            time.sleep(2)
            
            self.demonstrate_consumer_features()
            time.sleep(1)
            
            self.demonstrate_offset_management()
            
            self._logger.info("Demo completed successfully!")
            
        except Exception as e:
            self._logger.error(f"Demo failed: {str(e)}")
        finally:
            self.cleanup()
    
    def run_producer_mode(self) -> None:
        """Run application in producer mode."""
        self._logger.info("Running in producer mode...")
        self._running = True
        
        test_topic = "kafka-python-producer-topic"
        
        # Ensure topic exists
        if not self._topic_service.topic_exists(test_topic):
            self._topic_service.create_topic(test_topic, num_partitions=3)
        
        message_count = 0
        
        try:
            while self._running:
                message = {
                    "message_id": message_count,
                    "timestamp": time.time(),
                    "data": f"Producer message #{message_count}",
                    "producer_id": self._kafka_config.client_id
                }
                
                success = self._producer_service.send_message(
                    topic=test_topic,
                    message=message,
                    key=f"producer-key-{message_count}"
                )
                
                if success:
                    message_count += 1
                    self._logger.info(f"Sent message #{message_count}")
                
                time.sleep(1)  # Send a message every second
                
        except KeyboardInterrupt:
            self._logger.info("Producer mode interrupted")
        finally:
            self.cleanup()
    
    def run_consumer_mode(self) -> None:
        """Run application in consumer mode."""
        self._logger.info("Running in consumer mode...")
        self._running = True
        
        test_topic = "kafka-python-producer-topic"
        
        # Subscribe to topic
        if not self._consumer_service.subscribe([test_topic]):
            self._logger.error("Failed to subscribe to topics")
            return
        
        def message_handler(message: Dict[str, Any]) -> bool:
            """Handle consumed messages in consumer mode."""
            metadata = message.get('_kafka_metadata', {})
            message_data = {k: v for k, v in message.items() if k != '_kafka_metadata'}
            
            self._logger.info(
                f"[Consumer] Received message from {metadata.get('topic')} "
                f"[{metadata.get('partition')}:{metadata.get('offset')}]: {message_data}"
            )
            return True
        
        try:
            # Start consuming indefinitely
            self._consumer_service.consume_messages(
                message_handler=message_handler,
                max_messages=None,  # Unlimited
                timeout=1.0
            )
        except KeyboardInterrupt:
            self._logger.info("Consumer mode interrupted")
        finally:
            self.cleanup()
    
    def cleanup(self) -> None:
        """Clean up all resources."""
        self._logger.info("Cleaning up resources...")
        
        try:
            # Close services in reverse order of initialization
            if self._consumer_service:
                self._consumer_service.close()
            
            if self._producer_service:
                self._producer_service.close()
            
            if self._connection_service:
                self._connection_service.disconnect()
            
            self._logger.info("Cleanup completed successfully")
            
        except Exception as e:
            self._logger.error(f"Error during cleanup: {str(e)}")


def main() -> None:
    """Main entry point of the application."""
    app = KafkaApplication()
    
    # Initialize the application
    if not app.initialize():
        print("Failed to initialize application")
        sys.exit(1)
    
    # Check command line arguments for mode selection
    if len(sys.argv) > 1:
        mode = sys.argv[1].lower()
        
        if mode == "producer":
            app.run_producer_mode()
        elif mode == "consumer":
            app.run_consumer_mode()
        elif mode == "demo":
            app.run_demo()
        else:
            print("Invalid mode. Use: producer, consumer, or demo")
            sys.exit(1)
    else:
        # Default to demo mode
        app.run_demo()


if __name__ == "__main__":
    main()
