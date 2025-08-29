"""
Kafka Producer Service

This module provides producer functionality for sending messages to Kafka topics
with proper error handling, delivery confirmation, and retry mechanisms.
"""

import json
import time
from typing import Any, Dict, Optional, Callable
from confluent_kafka import Producer, KafkaError, KafkaException

from src.config import KafkaConfig
from src.utils import get_logger


class KafkaProducerService:
    """
    Service for producing messages to Kafka topics.
    
    This service handles message serialization, delivery confirmation,
    error handling, and retry logic for reliable message delivery.
    """
    
    def __init__(self, config: KafkaConfig) -> None:
        """
        Initialize the producer service.
        
        Args:
            config: Kafka configuration instance
        """
        self._config = config
        self._logger = get_logger()
        self._producer: Optional[Producer] = None
        self._delivery_reports: Dict[str, bool] = {}
        self._current_message_id: Optional[str] = None
    
    def initialize(self) -> bool:
        """
        Initialize the Kafka producer.
        
        Returns:
            True if producer initialized successfully, False otherwise
        """
        try:
            producer_config = self._config.get_producer_config()
            
            # Add additional producer-specific configurations
            producer_config.update({
                'acks': 'all',  # Wait for all replicas to acknowledge
                'compression.type': 'snappy',  # Enable compression
                'batch.size': 16384,  # Batch size in bytes
                'linger.ms': 10,  # Wait up to 10ms for batching
            })
            
            self._producer = Producer(producer_config)
            self._logger.info("Kafka producer initialized successfully")
            return True
            
        except Exception as e:
            self._logger.error(f"Failed to initialize Kafka producer: {str(e)}")
            return False
    
    def send_message(
        self,
        topic: str,
        message: Any,
        key: Optional[str] = None,
        headers: Optional[Dict[str, str]] = None,
        partition: Optional[int] = None
    ) -> bool:
        """
        Send a message to a Kafka topic.
        
        Args:
            topic: Target topic name
            message: Message data (will be JSON serialized)
            key: Optional message key
            headers: Optional message headers
            partition: Optional target partition
            
        Returns:
            True if message sent successfully, False otherwise
        """
        if self._producer is None:
            self._logger.error("Producer not initialized")
            return False
        
        try:
            # Serialize message to JSON
            serialized_message = self._serialize_message(message)
            if serialized_message is None:
                return False
            
            # Prepare message headers
            message_headers = self._prepare_headers(headers)
            
            # Send message with retry logic
            return self._send_with_retry(
                topic=topic,
                value=serialized_message,
                key=key,
                headers=message_headers,
                partition=partition
            )
            
        except Exception as e:
            self._logger.error(f"Unexpected error sending message: {str(e)}")
            return False
    
    def _send_with_retry(
        self,
        topic: str,
        value: str,
        key: Optional[str] = None,
        headers: Optional[Dict] = None,
        partition: Optional[int] = None
    ) -> bool:
        """
        Send message with retry logic.
        
        Args:
            topic: Target topic name
            value: Serialized message value
            key: Optional message key
            headers: Optional message headers
            partition: Optional target partition
            
        Returns:
            True if message sent successfully, False otherwise
        """
        max_retries = self._config.max_retries
        retry_backoff = self._config.retry_backoff_ms / 1000  # Convert to seconds
        
        for attempt in range(max_retries + 1):
            try:
                # Generate a unique message ID for tracking
                message_id = f"{topic}_{int(time.time() * 1000)}_{attempt}"
                
                # Prepare produce arguments
                produce_args = {
                    'topic': topic,
                    'value': value,
                    'key': key,
                    'headers': headers,
                    'callback': self._delivery_callback
                }
                
                # Only add partition if it's specified
                if partition is not None:
                    produce_args['partition'] = partition
                
                # Store message ID for tracking
                self._current_message_id = message_id
                
                # Send message
                self._producer.produce(**produce_args)
                
                # Poll for delivery reports more frequently
                poll_attempts = 0
                max_poll_attempts = 100  # 10 seconds of polling
                
                while poll_attempts < max_poll_attempts:
                    events = self._producer.poll(timeout=0.1)
                    poll_attempts += 1
                    
                    # Check if delivery report received
                    if message_id in self._delivery_reports:
                        result = self._delivery_reports.pop(message_id)
                        if result:
                            self._logger.info(f"Message sent successfully to topic '{topic}'")
                            return True
                        else:
                            break  # Delivery failed, will retry
                
                # If we reach here, either timeout or delivery failed
                if attempt < max_retries:
                    self._logger.warning(
                        f"Message delivery failed, retrying... (attempt {attempt + 1}/{max_retries + 1})"
                    )
                    # Clean up any pending delivery report
                    self._delivery_reports.pop(message_id, None)
                    time.sleep(retry_backoff)
                else:
                    self._logger.error(
                        f"Failed to send message to topic '{topic}' after {max_retries + 1} retries"
                    )
                    return False
                        
            except BufferError:
                if attempt < max_retries:
                    self._logger.warning("Producer queue full, retrying...")
                    time.sleep(retry_backoff)
                else:
                    self._logger.error("Producer queue full after all retries")
                    return False
                    
            except Exception as e:
                if attempt < max_retries:
                    self._logger.warning(f"Send attempt failed: {str(e)}, retrying...")
                    time.sleep(retry_backoff)
                else:
                    self._logger.error(f"All send attempts failed: {str(e)}")
                    return False
        
        return False
    
    def _delivery_callback(self, err: Optional[KafkaError], msg: Any) -> None:
        """
        Callback function for message delivery reports.
        
        Args:
            err: Kafka error if delivery failed
            msg: Message object
        """
        message_id = self._current_message_id
        if message_id is None:
            return
            
        if err is not None:
            self._logger.error(f"Message delivery failed: {str(err)}")
            self._delivery_reports[message_id] = False
        else:
            self._logger.debug(
                f"Message delivered to topic '{msg.topic()}' "
                f"partition [{msg.partition()}] at offset {msg.offset()}"
            )
            self._delivery_reports[message_id] = True
    
    def _wait_for_delivery(self, message_id: str, timeout: float = 10.0) -> bool:
        """
        Wait for message delivery confirmation.
        
        Args:
            message_id: Unique message identifier
            timeout: Maximum wait time in seconds
            
        Returns:
            True if message delivered successfully, False otherwise
        """
        start_time = time.time()
        
        while time.time() - start_time < timeout:
            if message_id in self._delivery_reports:
                result = self._delivery_reports.pop(message_id)
                return result
            time.sleep(0.1)
        
        # Timeout reached
        self._delivery_reports.pop(message_id, None)
        return False
    
    def _serialize_message(self, message: Any) -> Optional[str]:
        """
        Serialize message to JSON string.
        
        Args:
            message: Message data to serialize
            
        Returns:
            JSON string or None if serialization failed
        """
        try:
            if isinstance(message, str):
                return message
            return json.dumps(message, default=str)
        except (TypeError, ValueError) as e:
            self._logger.error(f"Failed to serialize message: {str(e)}")
            return None
    
    def _prepare_headers(self, headers: Optional[Dict[str, str]]) -> Optional[Dict[str, bytes]]:
        """
        Prepare message headers for Kafka.
        
        Args:
            headers: Dictionary of header key-value pairs
            
        Returns:
            Dictionary with byte-encoded values or None
        """
        if headers is None:
            return None
        
        try:
            return {
                key: value.encode('utf-8') if isinstance(value, str) else value
                for key, value in headers.items()
            }
        except Exception as e:
            self._logger.error(f"Failed to prepare headers: {str(e)}")
            return None
    
    def flush(self, timeout: float = 10.0) -> int:
        """
        Flush the producer queue.
        
        Args:
            timeout: Maximum time to wait for flushing
            
        Returns:
            Number of messages still in queue after flushing
        """
        if self._producer is None:
            self._logger.warning("Producer not initialized")
            return 0
        
        try:
            remaining = self._producer.flush(timeout=timeout)
            if remaining == 0:
                self._logger.info("All messages flushed successfully")
            else:
                self._logger.warning(f"{remaining} messages still in queue after flush")
            return remaining
        except Exception as e:
            self._logger.error(f"Error during flush: {str(e)}")
            return -1
    
    def get_queue_size(self) -> int:
        """
        Get the number of messages in the producer queue.
        
        Returns:
            Number of queued messages
        """
        if self._producer is None:
            return 0
        
        try:
            return len(self._producer)
        except Exception:
            return 0
    
    def close(self) -> None:
        """Close the producer and clean up resources."""
        if self._producer is not None:
            try:
                self._logger.info("Closing Kafka producer")
                self.flush()  # Ensure all messages are sent
                self._producer = None
            except Exception as e:
                self._logger.error(f"Error closing producer: {str(e)}")
        
        # Clear delivery reports
        self._delivery_reports.clear()
