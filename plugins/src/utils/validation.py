"""
Validation Utilities for SFTP Upload Module.

This module provides functions for environment validation, input validation,
and configuration checking for the SFTP upload system.
"""

import os
import logging
from pathlib import Path
from typing import Dict, Any, Optional


class ValidationError(Exception):
    """Custom exception for validation errors."""
    pass


def validate_environment(_script_dir: Path, _logger: logging.Logger) -> bool:
    """
    Validate environment and required files.
    
    Args:
        _script_dir: Script directory path
        _logger: Logger instance for logging
        
    Returns:
        bool: True if validation successful, False if failed
        
    Raises:
        ValidationError: If validation fails
    """
    try:
        # Check if utility modules exist
        required_files = [
            "utils/user_management.py",
            "utils/file_transfer.py",
            "utils/validation.py",
            "utils/make_password.py"
        ]
        
        for file_path in required_files:
            full_path = _script_dir / file_path
            if not full_path.exists():
                _logger.error(f"Required file not found: {full_path}")
                return False
                
        _logger.info("Environment validation completed")
        return True
        
    except Exception as e:
        _logger.error(f"Error during environment validation: {e}")
        raise ValidationError(f"Environment validation failed: {e}")


def validate_input_paths(_json_file_path: Path, _upload_order_path: Path, _logger: logging.Logger) -> None:
    """
    Validate input paths for file transfer operations.
    
    Args:
        _json_file_path: Path to JSON configuration file
        _upload_order_path: Path to upload directory
        _logger: Logger instance for logging
        
    Raises:
        ValidationError: If validation fails
    """
    try:
        # Validate JSON file exists
        if not _json_file_path.exists():
            error_msg = f"JSON file does not exist: {_json_file_path}"
            _logger.error(error_msg)
            raise ValidationError(error_msg)
        
        # Validate upload directory exists
        if not _upload_order_path.exists():
            error_msg = f"Upload directory does not exist: {_upload_order_path}"
            _logger.error(error_msg)
            raise ValidationError(error_msg)
        
        if not _upload_order_path.is_dir():
            error_msg = f"Upload path is not a directory: {_upload_order_path}"
            _logger.error(error_msg)
            raise ValidationError(error_msg)
        
        _logger.info("Input path validation completed")
        
    except ValidationError:
        raise
    except Exception as e:
        _logger.error(f"Error during input path validation: {e}")
        raise ValidationError(f"Input path validation failed: {e}")





###########################################################################
# This function will need to be changed if config JSON file is modified!
###########################################################################
def validate_json_structure(_json_data: Dict[str, Any], _logger: logging.Logger) -> None:
    """
    Validate JSON data structure for file transfer configuration.
    
    Args:
        _json_data: Parsed JSON data
        _logger: Logger instance for logging
        
    Raises:
        ValidationError: If validation fails
    """
    try:
        # Check if JSON has at least one order
        if not _json_data:
            error_msg = "JSON data is empty"
            _logger.error(error_msg)
            raise ValidationError(error_msg)
        
        # Get first order ID
        order_id = list(_json_data.keys())[0]
        order_data = _json_data[order_id]
        
        if not isinstance(order_data, dict):
            error_msg = f"Order data for {order_id} is not a dictionary"
            _logger.error(error_msg)
            raise ValidationError(error_msg)
        
        # Validate each sample
        for sample_name, sample_data in order_data.items():
            if not isinstance(sample_data, dict):
                error_msg = f"Sample data for {sample_name} is not a dictionary"
                _logger.error(error_msg)
                raise ValidationError(error_msg)
            
            # Validate file types
            for file_type, file_list in sample_data.items():
                if not isinstance(file_list, list):
                    error_msg = f"File list for {sample_name}/{file_type} is not a list"
                    _logger.error(error_msg)
                    raise ValidationError(error_msg)
                
                # Validate each file info
                for file_info in file_list:
                    if not isinstance(file_info, dict):
                        error_msg = f"File info in {sample_name}/{file_type} is not a dictionary"
                        _logger.error(error_msg)
                        raise ValidationError(error_msg)
                    
                    # Check required fields
                    required_fields = ['file_path', 'md5sum', 'file_transfer_structure']
                    for field in required_fields:
                        if field not in file_info:
                            error_msg = f"Missing required field '{field}' in file info for {sample_name}/{file_type}"
                            _logger.error(error_msg)
                            raise ValidationError(error_msg)
                    
                    # Validate file transfer structure
                    if file_info['file_transfer_structure'] != 3:
                        error_msg = f"File transfer structure is not 3: '{file_info['file_path']}'\nsFTP server requires file transfer structure 3, so Program terminated. Please check the file transfer structure in the JSON file."
                        _logger.error(error_msg)
                        raise ValidationError(error_msg)
        
        _logger.info("JSON structure validation completed")
        
    except ValidationError:
        raise
    except Exception as e:
        _logger.error(f"Error during JSON structure validation: {e}")
        raise ValidationError(f"JSON structure validation failed: {e}")



###########################################################################
# This function will need to be changed if config JSON file is modified!
###########################################################################
def validate_file_paths(_json_data: Dict[str, Any], _logger: logging.Logger) -> None:
    """
    Validate that all file paths in JSON data exist.
    
    Args:
        _json_data: Parsed JSON data
        _logger: Logger instance for logging
        
    Raises:
        ValidationError: If validation fails
    """
    try:
        order_id = list(_json_data.keys())[0]
        order_data = _json_data[order_id]
        
        missing_files = []
        
        for sample_name, sample_data in order_data.items():
            for file_type, file_list in sample_data.items():
                for file_info in file_list:
                    file_path = Path(file_info['file_path'])
                    if not file_path.exists():
                        missing_files.append(str(file_path))
        
        if missing_files:
            error_msg = f"The following files do not exist:\n" + "\n".join(missing_files)
            _logger.error(error_msg)
            raise ValidationError(error_msg)
        
        _logger.info("File path validation completed")
        
    except ValidationError:
        raise
    except Exception as e:
        _logger.error(f"Error during file path validation: {e}")
        raise ValidationError(f"File path validation failed: {e}")


