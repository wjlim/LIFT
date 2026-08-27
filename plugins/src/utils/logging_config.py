"""
Logging Configuration Utilities for SFTP Upload Module.

This module provides logging configuration functions following the project's
logging standards as specified in README.md.
"""

import sys
import logging
from typing import Optional, Any


def setup_logging(_name: str = __name__, _level: int = logging.INFO) -> logging.Logger:
    """
    Configure logging for SFTP upload scripts following project standards.
    
    Args:
        _name: Logger name (defaults to module name)
        _level: Logging level (defaults to INFO)
        
    Returns:
        logging.Logger: Configured logger instance
    """
    # Create logger
    logger = logging.getLogger(_name)
    logger.setLevel(_level)
    
    # Clear existing handlers to avoid duplicates
    logger.handlers.clear()
    
    # Create console handler (stderr for operational output)
    console_handler = logging.StreamHandler(sys.stderr)
    console_handler.setLevel(_level)
    
    # Create formatter with project standard format
    formatter = logging.Formatter(
        '%(asctime)s - %(name)s - %(levelname)s - %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S'
    )
    console_handler.setFormatter(formatter)
    
    # Add handler to logger
    logger.addHandler(console_handler)
    
    return logger


def get_logger(_name: str = __name__) -> logging.Logger:
    """
    Get a configured logger instance.
    
    Args:
        _name: Logger name (defaults to module name)
        
    Returns:
        logging.Logger: Configured logger instance
    """
    return setup_logging(_name)


def log_function_entry(_logger: logging.Logger, _function_name: str, _args: dict) -> None:
    """
    Log function entry with arguments.
    
    Args:
        _logger: Logger instance
        _function_name: Name of the function being entered
        _args: Function arguments (excluding sensitive data)
    """
    # Filter out sensitive arguments
    safe_args = {k: v for k, v in _args.items() 
                if k not in ['password', 'token', 'secret', 'key']}
    
    _logger.debug(f"Entering function: {_function_name} with args: {safe_args}")


def log_function_exit(_logger: logging.Logger, _function_name: str, _result: Optional[Any] = None) -> None:
    """
    Log function exit with result.
    
    Args:
        _logger: Logger instance
        _function_name: Name of the function being exited
        _result: Function result (optional)
    """
    if _result is not None:
        _logger.debug(f"Exiting function: {_function_name} with result: {_result}")
    else:
        _logger.debug(f"Exiting function: {_function_name}")


def log_error_with_context(_logger: logging.Logger, _error: Exception, _context: str) -> None:
    """
    Log error with context information.
    
    Args:
        _logger: Logger instance
        _error: Exception that occurred
        _context: Context where the error occurred
    """
    _logger.error(f"Error in {_context}: {type(_error).__name__}: {str(_error)}")


def log_processing_step(_logger: logging.Logger, _step: str, _data: Optional[dict] = None) -> None:
    """
    Log processing steps with structured data.
    
    Args:
        _logger: Logger instance
        _step: Processing step description
        _data: Additional data to log (optional)
    """
    if _data:
        # Filter out sensitive data
        safe_data = {k: v for k, v in _data.items() 
                    if k not in ['password', 'token', 'secret', 'key']}
        _logger.info(f"Processing step: {_step}", extra={"data": safe_data})
    else:
        _logger.info(f"Processing step: {_step}")


def log_transfer_progress(_logger: logging.Logger, _current: int, _total: int, _filename: str) -> None:
    """
    Log file transfer progress.
    
    Args:
        _logger: Logger instance
        _current: Current file number
        _total: Total number of files
        _filename: Name of the file being transferred
    """
    progress = (_current / _total) * 100 if _total > 0 else 0
    _logger.info(f"Transfer progress: {_current}/{_total} ({progress:.1f}%) - {_filename}")


def log_summary(_logger: logging.Logger, _operation: str, _success_count: int, _total_count: int) -> None:
    """
    Log operation summary.
    
    Args:
        _logger: Logger instance
        _operation: Operation name
        _success_count: Number of successful operations
        _total_count: Total number of operations
    """
    success_rate = (_success_count / _total_count) * 100 if _total_count > 0 else 0
    _logger.info(f"{_operation} summary: {_success_count}/{_total_count} successful ({success_rate:.1f}%)")
    
    if _success_count < _total_count:
        failed_count = _total_count - _success_count
        _logger.warning(f"{failed_count} operations failed") 