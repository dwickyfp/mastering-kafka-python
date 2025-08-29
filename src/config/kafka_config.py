"""
Kafka Configuration Module

This module provides centralized configuration management for Kafka connections
and settings. It follows clean architecture principles and PEP 8 standards.
"""

import os
from dataclasses import dataclass, field
from typing import List, Optional
from dotenv import load_dotenv


@dataclass(frozen=True)
class KafkaConfig:
    """
    Immutable configuration class for Kafka settings.
    
    This class encapsulates all Kafka-related configuration parameters,
    loading them from environment variables with sensible defaults.
    """
    
    bootstrap_servers: str = field(init=False)
    client_id: str = field(init=False)
    consumer_group_id: str = field(init=False)
    auto_offset_reset: str = field(init=False)
    enable_auto_commit: bool = field(init=False)
    max_retries: int = field(init=False)
    retry_backoff_ms: int = field(init=False)
    
    def __post_init__(self) -> None:
        """Initialize configuration from environment variables."""
        # Load environment variables
        load_dotenv()
        
        # Set configuration values using object.__setattr__ for frozen dataclass
        object.__setattr__(
            self, 'bootstrap_servers',
            os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
        )
        object.__setattr__(
            self, 'client_id',
            os.getenv('KAFKA_CLIENT_ID', 'kafka-python-client')
        )
        object.__setattr__(
            self, 'consumer_group_id',
            os.getenv('KAFKA_CONSUMER_GROUP_ID', 'kafka-python-group')
        )
        object.__setattr__(
            self, 'auto_offset_reset',
            os.getenv('KAFKA_AUTO_OFFSET_RESET', 'earliest')
        )
        object.__setattr__(
            self, 'enable_auto_commit',
            os.getenv('KAFKA_ENABLE_AUTO_COMMIT', 'false').lower() == 'true'
        )
        object.__setattr__(
            self, 'max_retries',
            int(os.getenv('KAFKA_MAX_RETRIES', '3'))
        )
        object.__setattr__(
            self, 'retry_backoff_ms',
            int(os.getenv('KAFKA_RETRY_BACKOFF_MS', '1000'))
        )
        
        # Validate configuration
        self._validate()
    
    def _validate(self) -> None:
        """Validate configuration parameters."""
        if not self.bootstrap_servers:
            raise ValueError("Bootstrap servers cannot be empty")
        
        if not self.client_id:
            raise ValueError("Client ID cannot be empty")
        
        if not self.consumer_group_id:
            raise ValueError("Consumer group ID cannot be empty")
        
        if self.auto_offset_reset not in ['earliest', 'latest', 'none']:
            raise ValueError(
                "Auto offset reset must be 'earliest', 'latest', or 'none'"
            )
        
        if self.max_retries < 0:
            raise ValueError("Max retries must be non-negative")
        
        if self.retry_backoff_ms < 0:
            raise ValueError("Retry backoff must be non-negative")
    
    def get_bootstrap_servers_list(self) -> List[str]:
        """Get bootstrap servers as a list."""
        return [server.strip() for server in self.bootstrap_servers.split(',')]
    
    def get_producer_config(self) -> dict:
        """Get configuration dictionary for Kafka producer."""
        return {
            'bootstrap.servers': self.bootstrap_servers,
            'client.id': self.client_id,
            'retries': self.max_retries,
            'retry.backoff.ms': self.retry_backoff_ms,
            # Simplified settings for better compatibility
            'acks': '1',                  # Wait for leader only (faster)
            'delivery.timeout.ms': 120000,  # 2 minutes total timeout
            'request.timeout.ms': 30000,   # 30 seconds request timeout
            'linger.ms': 0,               # Send immediately
            'batch.size': 16384,          # Standard batch size
        }
    
    def get_consumer_config(self) -> dict:
        """Get configuration dictionary for Kafka consumer."""
        return {
            'bootstrap.servers': self.bootstrap_servers,
            'client.id': self.client_id,
            'group.id': self.consumer_group_id,
            'auto.offset.reset': self.auto_offset_reset,
            'enable.auto.commit': self.enable_auto_commit,
        }
    
    def get_admin_config(self) -> dict:
        """Get configuration dictionary for Kafka admin client."""
        return {
            'bootstrap.servers': self.bootstrap_servers,
            'client.id': self.client_id,
        }


@dataclass(frozen=True)
class LoggingConfig:
    """Configuration for logging settings."""
    
    level: str = field(init=False)
    
    def __post_init__(self) -> None:
        """Initialize logging configuration from environment variables."""
        load_dotenv()
        object.__setattr__(
            self, 'level',
            os.getenv('LOG_LEVEL', 'INFO').upper()
        )


@dataclass(frozen=True)
class AppConfig:
    """Application-level configuration."""
    
    name: str = field(init=False)
    version: str = field(init=False)
    
    def __post_init__(self) -> None:
        """Initialize application configuration from environment variables."""
        load_dotenv()
        object.__setattr__(
            self, 'name',
            os.getenv('APP_NAME', 'mastering-kafka-python')
        )
        object.__setattr__(
            self, 'version',
            os.getenv('APP_VERSION', '1.0.0')
        )


def get_kafka_config() -> KafkaConfig:
    """Factory function to get Kafka configuration."""
    return KafkaConfig()


def get_logging_config() -> LoggingConfig:
    """Factory function to get logging configuration."""
    return LoggingConfig()


def get_app_config() -> AppConfig:
    """Factory function to get application configuration."""
    return AppConfig()
