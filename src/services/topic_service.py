"""
Kafka Topic Management Service

This module provides functionality for creating, deleting, and managing
Kafka topics with configurable parameters.
"""

from typing import Dict, List, Optional, Set
from confluent_kafka.admin import AdminClient, NewTopic, ConfigResource
from confluent_kafka import KafkaException

from src.config import KafkaConfig
from src.utils import get_logger


class TopicManagementService:
    """
    Service for managing Kafka topics.
    
    This service provides methods for creating, deleting, and configuring
    Kafka topics with proper error handling and validation.
    """
    
    def __init__(self, admin_client: AdminClient, config: KafkaConfig) -> None:
        """
        Initialize the topic management service.
        
        Args:
            admin_client: Kafka AdminClient instance
            config: Kafka configuration instance
        """
        self._admin_client = admin_client
        self._config = config
        self._logger = get_logger()
    
    def create_topic(
        self,
        topic_name: str,
        num_partitions: int = 1,
        replication_factor: int = 1,
        config: Optional[Dict[str, str]] = None
    ) -> bool:
        """
        Create a new Kafka topic.
        
        Args:
            topic_name: Name of the topic to create
            num_partitions: Number of partitions for the topic
            replication_factor: Replication factor for the topic
            config: Additional topic configuration parameters
            
        Returns:
            True if topic created successfully, False otherwise
        """
        try:
            # Validate parameters
            if not self._validate_topic_parameters(
                topic_name, num_partitions, replication_factor
            ):
                return False
            
            # Check if topic already exists
            if self.topic_exists(topic_name):
                self._logger.warning(f"Topic '{topic_name}' already exists")
                return True
            
            self._logger.info(
                f"Creating topic '{topic_name}' with {num_partitions} "
                f"partition(s) and replication factor {replication_factor}"
            )
            
            # Create NewTopic object
            topic_config = config or {}
            new_topic = NewTopic(
                topic=topic_name,
                num_partitions=num_partitions,
                replication_factor=replication_factor,
                config=topic_config
            )
            
            # Create topic
            future_results = self._admin_client.create_topics([new_topic])
            
            # Wait for the operation to complete
            for topic, future in future_results.items():
                try:
                    future.result(timeout=30)  # Wait up to 30 seconds
                    self._logger.info(f"Successfully created topic '{topic}'")
                    return True
                except Exception as e:
                    self._logger.error(f"Failed to create topic '{topic}': {str(e)}")
                    return False
                    
        except Exception as e:
            self._logger.error(f"Unexpected error creating topic '{topic_name}': {str(e)}")
            return False
    
    def delete_topic(self, topic_name: str) -> bool:
        """
        Delete a Kafka topic.
        
        Args:
            topic_name: Name of the topic to delete
            
        Returns:
            True if topic deleted successfully, False otherwise
        """
        try:
            if not topic_name:
                self._logger.error("Topic name cannot be empty")
                return False
            
            # Check if topic exists
            if not self.topic_exists(topic_name):
                self._logger.warning(f"Topic '{topic_name}' does not exist")
                return True
            
            self._logger.info(f"Deleting topic '{topic_name}'")
            
            # Delete topic
            future_results = self._admin_client.delete_topics([topic_name])
            
            # Wait for the operation to complete
            for topic, future in future_results.items():
                try:
                    future.result(timeout=30)  # Wait up to 30 seconds
                    self._logger.info(f"Successfully deleted topic '{topic}'")
                    return True
                except Exception as e:
                    self._logger.error(f"Failed to delete topic '{topic}': {str(e)}")
                    return False
                    
        except Exception as e:
            self._logger.error(f"Unexpected error deleting topic '{topic_name}': {str(e)}")
            return False
    
    def topic_exists(self, topic_name: str) -> bool:
        """
        Check if a topic exists.
        
        Args:
            topic_name: Name of the topic to check
            
        Returns:
            True if topic exists, False otherwise
        """
        try:
            metadata = self._admin_client.list_topics(timeout=10)
            return topic_name in metadata.topics
        except Exception as e:
            self._logger.error(f"Error checking topic existence: {str(e)}")
            return False
    
    def list_topics(self) -> List[str]:
        """
        Get list of all topics.
        
        Returns:
            List of topic names
        """
        try:
            metadata = self._admin_client.list_topics(timeout=10)
            return list(metadata.topics.keys())
        except Exception as e:
            self._logger.error(f"Error listing topics: {str(e)}")
            return []
    
    def get_topic_metadata(self, topic_name: str) -> Optional[Dict]:
        """
        Get metadata for a specific topic.
        
        Args:
            topic_name: Name of the topic
            
        Returns:
            Dictionary containing topic metadata or None if not found
        """
        try:
            metadata = self._admin_client.list_topics(topic=topic_name, timeout=10)
            
            if topic_name not in metadata.topics:
                return None
            
            topic_metadata = metadata.topics[topic_name]
            
            return {
                'name': topic_name,
                'partitions': len(topic_metadata.partitions),
                'partition_details': {
                    partition_id: {
                        'leader': partition.leader,
                        'replicas': partition.replicas,
                        'isrs': partition.isrs
                    }
                    for partition_id, partition in topic_metadata.partitions.items()
                }
            }
            
        except Exception as e:
            self._logger.error(f"Error getting topic metadata: {str(e)}")
            return None
    
    def get_topic_config(self, topic_name: str) -> Optional[Dict[str, str]]:
        """
        Get configuration for a specific topic.
        
        Args:
            topic_name: Name of the topic
            
        Returns:
            Dictionary containing topic configuration or None if not found
        """
        try:
            resource = ConfigResource(ConfigResource.Type.TOPIC, topic_name)
            future_results = self._admin_client.describe_configs([resource])
            
            for resource, future in future_results.items():
                try:
                    config_result = future.result(timeout=10)
                    return {
                        config_entry.name: config_entry.value
                        for config_entry in config_result.values()
                    }
                except Exception as e:
                    self._logger.error(
                        f"Failed to get config for topic '{topic_name}': {str(e)}"
                    )
                    return None
                    
        except Exception as e:
            self._logger.error(f"Error getting topic configuration: {str(e)}")
            return None
    
    def _validate_topic_parameters(
        self,
        topic_name: str,
        num_partitions: int,
        replication_factor: int
    ) -> bool:
        """
        Validate topic creation parameters.
        
        Args:
            topic_name: Name of the topic
            num_partitions: Number of partitions
            replication_factor: Replication factor
            
        Returns:
            True if parameters are valid, False otherwise
        """
        if not topic_name or not topic_name.strip():
            self._logger.error("Topic name cannot be empty")
            return False
        
        if num_partitions <= 0:
            self._logger.error("Number of partitions must be positive")
            return False
        
        if replication_factor <= 0:
            self._logger.error("Replication factor must be positive")
            return False
        
        # Check for invalid characters in topic name
        invalid_chars = ['/', '\\', ',', '\u0000', ':', '"', '\'', ';', '*', '?', ' ', '\t', '\r', '\n']
        if any(char in topic_name for char in invalid_chars):
            self._logger.error(f"Topic name '{topic_name}' contains invalid characters")
            return False
        
        return True
