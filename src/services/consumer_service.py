"""
Kafka Consumer Service

This module provides consumer functionality for reading messages from Kafka topics
with support for consumer groups, manual offset management, and error handling.
"""

import json
import time
from typing import Any, Callable, Dict, List, Optional
from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition

from src.config import KafkaConfig
from src.utils import get_logger


class KafkaConsumerService:
    """
    Service for consuming messages from Kafka topics.
    
    This service handles message deserialization, offset management,
    error handling, and consumer group coordination.
    """
    
    def __init__(self, config: KafkaConfig) -> None:
        """
        Initialize the consumer service.
        
        Args:
            config: Kafka configuration instance
        """
        self._config = config
        self._logger = get_logger()
        self._consumer: Optional[Consumer] = None
        self._subscribed_topics: List[str] = []
        self._running = False
    
    def initialize(self) -> bool:
        """
        Initialize the Kafka consumer.
        
        Returns:
            True if consumer initialized successfully, False otherwise
        """
        try:
            consumer_config = self._config.get_consumer_config()
            
            # Add additional consumer-specific configurations
            consumer_config.update({
                'session.timeout.ms': 30000,  # 30 seconds
                'heartbeat.interval.ms': 10000,  # 10 seconds
                'max.poll.interval.ms': 300000,  # 5 minutes
                'fetch.min.bytes': 1,
                # Removed fetch.max.wait.ms as it's not supported in confluent-kafka
            })
            
            self._consumer = Consumer(consumer_config)
            self._logger.info("Kafka consumer initialized successfully")
            return True
            
        except Exception as e:
            self._logger.error(f"Failed to initialize Kafka consumer: {str(e)}")
            return False
    
    def subscribe(self, topics: List[str]) -> bool:
        """
        Subscribe to Kafka topics.
        
        Args:
            topics: List of topic names to subscribe to
            
        Returns:
            True if subscription successful, False otherwise
        """
        if self._consumer is None:
            self._logger.error("Consumer not initialized")
            return False
        
        if not topics:
            self._logger.error("Topics list cannot be empty")
            return False
        
        try:
            self._consumer.subscribe(topics)
            self._subscribed_topics = topics
            self._logger.info(f"Subscribed to topics: {', '.join(topics)}")
            return True
            
        except Exception as e:
            self._logger.error(f"Failed to subscribe to topics: {str(e)}")
            return False
    
    def consume_messages(
        self,
        message_handler: Callable[[Dict[str, Any]], bool],
        max_messages: Optional[int] = None,
        timeout: float = 1.0
    ) -> None:
        """
        Start consuming messages from subscribed topics.
        
        Args:
            message_handler: Function to handle consumed messages
            max_messages: Maximum number of messages to consume (None for unlimited)
            timeout: Polling timeout in seconds
        """
        if self._consumer is None:
            self._logger.error("Consumer not initialized")
            return
        
        if not self._subscribed_topics:
            self._logger.error("No topics subscribed")
            return
        
        self._running = True
        consumed_count = 0
        
        try:
            self._logger.info("Starting message consumption...")
            
            while self._running:
                try:
                    # Poll for messages
                    msg = self._consumer.poll(timeout=timeout)
                    
                    if msg is None:
                        continue
                    
                    if msg.error():
                        if msg.error().code() == KafkaError._PARTITION_EOF:
                            self._logger.debug(
                                f"Reached end of partition {msg.partition()} "
                                f"for topic {msg.topic()}"
                            )
                        else:
                            self._logger.error(f"Consumer error: {msg.error()}")
                        continue
                    
                    # Process message
                    if self._process_message(msg, message_handler):
                        consumed_count += 1
                        
                        # Check if we've reached the maximum message count
                        if max_messages is not None and consumed_count >= max_messages:
                            self._logger.info(f"Consumed {consumed_count} messages, stopping")
                            break
                    
                except KafkaException as e:
                    self._logger.error(f"Kafka exception during consumption: {str(e)}")
                    if self._should_reconnect(e):
                        self._reconnect()
                
                except Exception as e:
                    self._logger.error(f"Unexpected error during consumption: {str(e)}")
                    time.sleep(1)  # Brief pause before continuing
                    
        except KeyboardInterrupt:
            self._logger.info("Consumer interrupted by user")
        finally:
            self._running = False
            self._logger.info(f"Message consumption stopped. Total consumed: {consumed_count}")
    
    def _process_message(
        self,
        msg: Any,
        message_handler: Callable[[Dict[str, Any]], bool]
    ) -> bool:
        """
        Process a single message.
        
        Args:
            msg: Kafka message object
            message_handler: Function to handle the message
            
        Returns:
            True if message processed successfully, False otherwise
        """
        try:
            # Deserialize message
            message_data = self._deserialize_message(msg)
            if message_data is None:
                return False
            
            # Add metadata to message
            message_data.update({
                '_kafka_metadata': {
                    'topic': msg.topic(),
                    'partition': msg.partition(),
                    'offset': msg.offset(),
                    'timestamp': msg.timestamp(),
                    'key': msg.key().decode('utf-8') if msg.key() else None,
                    'headers': self._decode_headers(msg.headers()) if msg.headers() else {}
                }
            })
            
            # Call message handler
            if message_handler(message_data):
                # Commit offset manually if auto-commit is disabled
                if not self._config.enable_auto_commit:
                    self._commit_offset(msg)
                return True
            else:
                self._logger.warning("Message handler returned False, skipping offset commit")
                return False
                
        except Exception as e:
            self._logger.error(f"Error processing message: {str(e)}")
            return False
    
    def _deserialize_message(self, msg: Any) -> Optional[Dict[str, Any]]:
        """
        Deserialize message value from JSON.
        
        Args:
            msg: Kafka message object
            
        Returns:
            Deserialized message data or None if deserialization failed
        """
        try:
            if msg.value() is None:
                return {}
            
            value_str = msg.value().decode('utf-8')
            
            # Try to parse as JSON, fallback to string
            try:
                return json.loads(value_str)
            except json.JSONDecodeError:
                return {'raw_message': value_str}
                
        except Exception as e:
            self._logger.error(f"Failed to deserialize message: {str(e)}")
            return None
    
    def _decode_headers(self, headers: List) -> Dict[str, str]:
        """
        Decode message headers.
        
        Args:
            headers: List of header tuples
            
        Returns:
            Dictionary of decoded headers
        """
        try:
            return {
                key: value.decode('utf-8') if isinstance(value, bytes) else value
                for key, value in headers
            }
        except Exception as e:
            self._logger.error(f"Failed to decode headers: {str(e)}")
            return {}
    
    def _commit_offset(self, msg: Any) -> bool:
        """
        Manually commit message offset.
        
        Args:
            msg: Kafka message object
            
        Returns:
            True if commit successful, False otherwise
        """
        try:
            # Create TopicPartition with next offset
            tp = TopicPartition(msg.topic(), msg.partition(), msg.offset() + 1)
            self._consumer.commit(offsets=[tp])
            
            self._logger.debug(
                f"Committed offset {msg.offset() + 1} for topic {msg.topic()} "
                f"partition {msg.partition()}"
            )
            return True
            
        except Exception as e:
            self._logger.error(f"Failed to commit offset: {str(e)}")
            return False
    
    def commit_offset_sync(self) -> bool:
        """
        Synchronously commit current offsets.
        
        Returns:
            True if commit successful, False otherwise
        """
        if self._consumer is None:
            self._logger.error("Consumer not initialized")
            return False
        
        try:
            self._consumer.commit()
            self._logger.debug("Successfully committed current offsets")
            return True
        except Exception as e:
            self._logger.error(f"Failed to commit offsets: {str(e)}")
            return False
    
    def commit_offset_async(self) -> None:
        """Asynchronously commit current offsets."""
        if self._consumer is None:
            self._logger.error("Consumer not initialized")
            return
        
        try:
            self._consumer.commit(asynchronous=True)
            self._logger.debug("Initiated async offset commit")
        except Exception as e:
            self._logger.error(f"Failed to initiate async offset commit: {str(e)}")
    
    def _should_reconnect(self, exception: KafkaException) -> bool:
        """
        Determine if consumer should attempt to reconnect.
        
        Args:
            exception: KafkaException that occurred
            
        Returns:
            True if reconnection should be attempted, False otherwise
        """
        # List of errors that warrant reconnection attempts
        reconnectable_errors = [
            KafkaError._TRANSPORT,
            KafkaError._ALL_BROKERS_DOWN,
            KafkaError._NETWORK_EXCEPTION,
        ]
        
        return any(
            error in str(exception) for error in reconnectable_errors
        )
    
    def _reconnect(self) -> bool:
        """
        Attempt to reconnect the consumer.
        
        Returns:
            True if reconnection successful, False otherwise
        """
        self._logger.info("Attempting consumer reconnection...")
        
        try:
            # Close current consumer
            if self._consumer is not None:
                self._consumer.close()
            
            # Reinitialize consumer
            if self.initialize():
                # Resubscribe to topics
                if self.subscribe(self._subscribed_topics):
                    self._logger.info("Consumer reconnected successfully")
                    return True
            
            self._logger.error("Failed to reconnect consumer")
            return False
            
        except Exception as e:
            self._logger.error(f"Error during reconnection: {str(e)}")
            return False
    
    def get_consumer_group_metadata(self) -> Optional[Dict]:
        """
        Get consumer group metadata.
        
        Returns:
            Dictionary containing consumer group information or None
        """
        if self._consumer is None:
            return None
        
        try:
            assignment = self._consumer.assignment()
            return {
                'group_id': self._config.consumer_group_id,
                'assigned_partitions': [
                    {
                        'topic': tp.topic,
                        'partition': tp.partition,
                        'offset': tp.offset
                    }
                    for tp in assignment
                ]
            }
        except Exception as e:
            self._logger.error(f"Failed to get consumer group metadata: {str(e)}")
            return None
    
    def stop(self) -> None:
        """Stop message consumption."""
        self._running = False
        self._logger.info("Consumer stop requested")
    
    def close(self) -> None:
        """Close the consumer and clean up resources."""
        self._running = False
        
        if self._consumer is not None:
            try:
                self._logger.info("Closing Kafka consumer")
                # Commit any pending offsets
                if not self._config.enable_auto_commit:
                    self.commit_offset_sync()
                self._consumer.close()
                self._consumer = None
            except Exception as e:
                self._logger.error(f"Error closing consumer: {str(e)}")
        
        self._subscribed_topics.clear()
