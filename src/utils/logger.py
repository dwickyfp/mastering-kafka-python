"""
Logging Utility Module

This module provides centralized logging functionality for the Kafka application.
It follows clean architecture principles and supports configurable log levels.
"""

import logging
import sys
from typing import Optional

from src.config import get_logging_config


class KafkaLogger:
    """
    Centralized logger for Kafka operations.
    
    This class provides a singleton logger instance with configurable
    formatting and log levels based on environment configuration.
    """
    
    _instance: Optional['KafkaLogger'] = None
    _logger: Optional[logging.Logger] = None
    
    def __new__(cls) -> 'KafkaLogger':
        """Ensure singleton pattern for logger instance."""
        if cls._instance is None:
            cls._instance = super().__new__(cls)
            cls._instance._setup_logger()
        return cls._instance
    
    def _setup_logger(self) -> None:
        """Setup the logger with appropriate configuration."""
        if self._logger is not None:
            return
        
        config = get_logging_config()
        
        # Create logger
        self._logger = logging.getLogger('kafka_app')
        self._logger.setLevel(getattr(logging, config.level))
        
        # Prevent duplicate handlers
        if self._logger.handlers:
            return
        
        # Create console handler
        handler = logging.StreamHandler(sys.stdout)
        handler.setLevel(getattr(logging, config.level))
        
        # Create formatter
        formatter = logging.Formatter(
            '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
        )
        handler.setFormatter(formatter)
        
        # Add handler to logger
        self._logger.addHandler(handler)
    
    def get_logger(self) -> logging.Logger:
        """Get the configured logger instance."""
        if self._logger is None:
            self._setup_logger()
        return self._logger
    
    def info(self, message: str) -> None:
        """Log info message."""
        self.get_logger().info(message)
    
    def debug(self, message: str) -> None:
        """Log debug message."""
        self.get_logger().debug(message)
    
    def warning(self, message: str) -> None:
        """Log warning message."""
        self.get_logger().warning(message)
    
    def error(self, message: str) -> None:
        """Log error message."""
        self.get_logger().error(message)
    
    def critical(self, message: str) -> None:
        """Log critical message."""
        self.get_logger().critical(message)


def get_logger() -> KafkaLogger:
    """Factory function to get the Kafka logger instance."""
    return KafkaLogger()
