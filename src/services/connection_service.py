"""
Kafka Connection Management Service

This module provides connection management functionality for Kafka brokers,
including connection establishment, verification, and health checks.
"""

from typing import Dict, Optional, List
from confluent_kafka.admin import AdminClient
from confluent_kafka import KafkaException

from src.config import KafkaConfig
from src.utils import get_logger


class KafkaConnectionService:
    """
    Service for managing Kafka broker connections.
    
    This service handles connection establishment, verification,
    and health monitoring for Kafka brokers.
    """
    
    def __init__(self, config: KafkaConfig) -> None:
        """
        Initialize the connection service.
        
        Args:
            config: Kafka configuration instance
        """
        self._config = config
        self._logger = get_logger()
        self._admin_client: Optional[AdminClient] = None
    
    def connect(self) -> bool:
        """
        Establish connection to Kafka brokers.
        
        Returns:
            True if connection successful, False otherwise
        """
        try:
            self._logger.info(
                f"Attempting to connect to Kafka brokers: "
                f"{self._config.bootstrap_servers}"
            )
            
            admin_config = self._config.get_admin_config()
            self._admin_client = AdminClient(admin_config)
            
            # Verify connection by getting cluster metadata
            if self._verify_connection():
                self._logger.info("Successfully connected to Kafka brokers")
                return True
            else:
                self._logger.error("Failed to verify Kafka connection")
                return False
                
        except Exception as e:
            self._logger.error(f"Failed to connect to Kafka brokers: {str(e)}")
            return False
    
    def _verify_connection(self) -> bool:
        """
        Verify the connection by retrieving cluster metadata.
        
        Returns:
            True if connection is verified, False otherwise
        """
        if self._admin_client is None:
            return False
        
        try:
            # Try to get cluster metadata with timeout
            metadata = self._admin_client.list_topics(timeout=10)
            
            if metadata.brokers:
                broker_count = len(metadata.brokers)
                self._logger.info(f"Connected to {broker_count} Kafka broker(s)")
                return True
            else:
                self._logger.error("No brokers found in cluster metadata")
                return False
                
        except KafkaException as e:
            self._logger.error(f"Kafka error during connection verification: {str(e)}")
            return False
        except Exception as e:
            self._logger.error(f"Unexpected error during connection verification: {str(e)}")
            return False
    
    def check_connection_status(self) -> bool:
        """
        Check current connection status.
        
        Returns:
            True if connected and responsive, False otherwise
        """
        if self._admin_client is None:
            self._logger.warning("No admin client available for status check")
            return False
        
        try:
            # Quick metadata check to verify connectivity
            metadata = self._admin_client.list_topics(timeout=5)
            return metadata.brokers is not None and len(metadata.brokers) > 0
            
        except Exception as e:
            self._logger.error(f"Connection status check failed: {str(e)}")
            return False
    
    def get_cluster_metadata(self) -> Optional[Dict]:
        """
        Get cluster metadata information.
        
        Returns:
            Dictionary containing cluster metadata or None if unavailable
        """
        if self._admin_client is None:
            self._logger.error("No admin client available for metadata retrieval")
            return None
        
        try:
            metadata = self._admin_client.list_topics(timeout=10)
            
            cluster_info = {
                'cluster_id': metadata.cluster_id,
                'brokers': {},
                'topics': list(metadata.topics.keys())
            }
            
            # Add broker information
            for broker_id, broker in metadata.brokers.items():
                cluster_info['brokers'][broker_id] = {
                    'host': broker.host,
                    'port': broker.port
                }
            
            return cluster_info
            
        except Exception as e:
            self._logger.error(f"Failed to retrieve cluster metadata: {str(e)}")
            return None
    
    def get_broker_list(self) -> List[str]:
        """
        Get list of available brokers.
        
        Returns:
            List of broker addresses
        """
        metadata = self.get_cluster_metadata()
        if metadata and 'brokers' in metadata:
            return [
                f"{broker['host']}:{broker['port']}"
                for broker in metadata['brokers'].values()
            ]
        return []
    
    def disconnect(self) -> None:
        """Cleanup connection resources."""
        if self._admin_client is not None:
            self._logger.info("Disconnecting from Kafka brokers")
            self._admin_client = None
    
    def get_admin_client(self) -> Optional[AdminClient]:
        """
        Get the admin client instance.
        
        Returns:
            AdminClient instance if connected, None otherwise
        """
        return self._admin_client
