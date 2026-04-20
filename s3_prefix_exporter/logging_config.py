"""Logging configuration with structured logging support."""

import logging
import logging.config
import json
import sys
from typing import Dict, Any
from datetime import datetime


class StructuredFormatter(logging.Formatter):
    """Custom formatter that outputs structured JSON logs."""
    
    def format(self, record: logging.LogRecord) -> str:
        """Format log record as structured JSON."""
        log_entry = {
            'timestamp': datetime.utcnow().isoformat() + 'Z',
            'level': record.levelname,
            'logger': record.name,
            'message': record.getMessage(),
        }
        
        # Add extra fields if present
        if hasattr(record, 'bucket'):
            log_entry['bucket'] = record.bucket
        if hasattr(record, 'pattern'):
            log_entry['pattern'] = record.pattern
        if hasattr(record, 'prefix'):
            log_entry['prefix'] = record.prefix
        if hasattr(record, 'error_type'):
            log_entry['error_type'] = record.error_type
        if hasattr(record, 'error_code'):
            log_entry['error_code'] = record.error_code
        if hasattr(record, 'duration'):
            log_entry['duration'] = record.duration
        if hasattr(record, 'operation'):
            log_entry['operation'] = record.operation
        if hasattr(record, 'component'):
            log_entry['component'] = record.component
        if hasattr(record, 'retry_attempt'):
            log_entry['retry_attempt'] = record.retry_attempt
        if hasattr(record, 'http_status'):
            log_entry['http_status'] = record.http_status
        if hasattr(record, 'aws_request_id'):
            log_entry['aws_request_id'] = record.aws_request_id
        
        # Add exception info if present
        if record.exc_info:
            log_entry['exception'] = self.formatException(record.exc_info)
            log_entry['exception_type'] = record.exc_info[0].__name__ if record.exc_info[0] else None
        
        return json.dumps(log_entry)


def setup_logging(log_level: str = 'INFO', structured: bool = True) -> None:
    """Set up logging configuration.
    
    Args:
        log_level: Logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL)
        structured: Whether to use structured JSON logging
    """
    # Convert log level string to logging constant
    numeric_level = getattr(logging, log_level.upper(), logging.INFO)
    
    # Configure logging
    if structured:
        # Use structured JSON formatter
        formatter = StructuredFormatter()
    else:
        # Use standard formatter
        formatter = logging.Formatter(
            '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
        )
    
    # Set up console handler
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setFormatter(formatter)
    console_handler.setLevel(numeric_level)
    
    # Configure root logger
    root_logger = logging.getLogger()
    root_logger.setLevel(numeric_level)
    root_logger.handlers.clear()  # Remove any existing handlers
    root_logger.addHandler(console_handler)
    
    # Set specific logger levels
    logging.getLogger('boto3').setLevel(logging.WARNING)
    logging.getLogger('botocore').setLevel(logging.WARNING)
    logging.getLogger('urllib3').setLevel(logging.WARNING)
    
    # Log startup message
    logger = logging.getLogger(__name__)
    logger.info("Logging configured", extra={
        'log_level': log_level,
        'structured': structured
    })


def get_logger(name: str) -> logging.Logger:
    """Get a logger with the specified name.
    
    Args:
        name: Logger name
        
    Returns:
        Configured logger instance
    """
    return logging.getLogger(name)


def log_error(logger: logging.Logger, message: str, error_type: str = None, 
              error_code: str = None, component: str = None, operation: str = None,
              bucket: str = None, pattern: str = None, prefix: str = None,
              duration: float = None, retry_attempt: int = None,
              http_status: int = None, aws_request_id: str = None, 
              exc_info: bool = False) -> None:
    """Log an error with structured context information.
    
    Args:
        logger: Logger instance to use
        message: Error message
        error_type: Type of error (e.g., 's3_error', 'network_error')
        error_code: Specific error code (e.g., 'AccessDenied', 'NoSuchBucket')
        component: Component where error occurred (e.g., 's3_client', 'poller')
        operation: Operation being performed (e.g., 'list_objects', 'discover_prefixes')
        bucket: S3 bucket name (if applicable)
        pattern: Pattern being processed (if applicable)
        prefix: S3 prefix being processed (if applicable)
        duration: Operation duration in seconds (if applicable)
        retry_attempt: Retry attempt number (if applicable)
        http_status: HTTP status code (if applicable)
        aws_request_id: AWS request ID (if applicable)
        exc_info: Whether to include exception information
    """
    extra = {}
    if error_type:
        extra['error_type'] = error_type
    if error_code:
        extra['error_code'] = error_code
    if component:
        extra['component'] = component
    if operation:
        extra['operation'] = operation
    if bucket:
        extra['bucket'] = bucket
    if pattern:
        extra['pattern'] = pattern
    if prefix:
        extra['prefix'] = prefix
    if duration is not None:
        extra['duration'] = duration
    if retry_attempt is not None:
        extra['retry_attempt'] = retry_attempt
    if http_status is not None:
        extra['http_status'] = http_status
    if aws_request_id:
        extra['aws_request_id'] = aws_request_id
    
    logger.error(message, extra=extra, exc_info=exc_info)


def log_warning(logger: logging.Logger, message: str, component: str = None, 
                operation: str = None, bucket: str = None, pattern: str = None,
                prefix: str = None, duration: float = None) -> None:
    """Log a warning with structured context information.
    
    Args:
        logger: Logger instance to use
        message: Warning message
        component: Component where warning occurred
        operation: Operation being performed
        bucket: S3 bucket name (if applicable)
        pattern: Pattern being processed (if applicable)
        prefix: S3 prefix being processed (if applicable)
        duration: Operation duration in seconds (if applicable)
    """
    extra = {}
    if component:
        extra['component'] = component
    if operation:
        extra['operation'] = operation
    if bucket:
        extra['bucket'] = bucket
    if pattern:
        extra['pattern'] = pattern
    if prefix:
        extra['prefix'] = prefix
    if duration is not None:
        extra['duration'] = duration
    
    logger.warning(message, extra=extra)