"""
File Transfer Utilities for SFTP Upload Module.

This module provides functions for file transfer operations including
rsync-based transfers, MD5 verification, and file validation.
"""

import subprocess
import logging
import sys
from pathlib import Path
from typing import Optional, Dict, Any
from dataclasses import dataclass


@dataclass
class FileTransferResult:
    """Data class for file transfer results."""
    success: bool
    source_path: Path
    dest_path: Path
    error_message: Optional[str] = None


class FileTransferError(Exception):
    """Custom exception for file transfer errors."""
    pass


def transfer_file_with_rsync(_source_path: Path, _dest_path: Path, _logger: logging.Logger) -> FileTransferResult:
    """
    Transfer a file using rsync -azL command.
    
    Args:
        _source_path: Source file path
        _dest_path: Destination file path
        _logger: Logger instance for logging
        
    Returns:
        FileTransferResult: Result of the transfer operation
        
    Raises:
        FileTransferError: If transfer fails
    """
    try:
        # Validate source file exists
        if not _source_path.exists():
            error_msg = f"Source file does not exist: {_source_path}"
            _logger.error(error_msg)
            return FileTransferResult(
                success=False,
                source_path=_source_path,
                dest_path=_dest_path,
                error_message=error_msg
            )
        
        # Create destination directory if it doesn't exist
        _dest_path.parent.mkdir(parents=True, exist_ok=True)
        
        # Execute rsync command
        cmd = ['rsync', '-azL', str(_source_path), str(_dest_path)]
        _logger.info(f"Transferring file: {_source_path.name}")
        
        timeout_sec = 600
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout_sec)
        
        if result.returncode == 0:
            _logger.info(f"File transfer completed: {_source_path} -> {_dest_path}")
            return FileTransferResult(
                success=True,
                source_path=_source_path,
                dest_path=_dest_path
            )
        else:
            error_msg = f"rsync failed: {result.stderr}"
            _logger.error(f"File transfer failed: {_source_path} - {error_msg}")
            return FileTransferResult(
                success=False,
                source_path=_source_path,
                dest_path=_dest_path,
                error_message=error_msg
            )
            
    except subprocess.TimeoutExpired:
        error_msg = f"Transfer timeout after {timeout_sec//60} minutes"
        _logger.error(f"File transfer timeout: {_source_path} - {error_msg}")
        return FileTransferResult(
            success=False,
            source_path=_source_path,
            dest_path=_dest_path,
            error_message=error_msg
        )
    except Exception as e:
        error_msg = f"Unexpected error during transfer: {e}"
        _logger.error(f"File transfer error: {_source_path} - {error_msg}")
        return FileTransferResult(
            success=False,
            source_path=_source_path,
            dest_path=_dest_path,
            error_message=error_msg
        )


def calculate_md5(_file_path: Path, _logger: logging.Logger) -> Optional[str]:
    """
    Calculate MD5 checksum of a file.
    
    Args:
        _file_path: Path to the file
        _logger: Logger instance for logging
        
    Returns:
        Optional[str]: MD5 checksum if successful, None otherwise
    """
    try:
        if not _file_path.exists():
            _logger.error(f"File does not exist for MD5 calculation: {_file_path}")
            return None
            
        cmd = ['md5sum', str(_file_path)]
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
        
        if result.returncode == 0:
            md5_checksum = result.stdout.split()[0]
            return md5_checksum
        else:
            _logger.error(f"MD5 calculation failed: {_file_path} - {result.stderr}")
            return None
            
    except subprocess.TimeoutExpired:
        _logger.error(f"MD5 calculation timeout: {_file_path}")
        return None
    except Exception as e:
        _logger.error(f"MD5 calculation error: {_file_path} - {e}")
        return None


def verify_file_transfer(_source_path: Path, _dest_path: Path, _expected_md5: str, _logger: logging.Logger) -> bool:
    """
    Verify file transfer using MD5 checksum.
    
    Args:
        _source_path: Original file path
        _dest_path: Transferred file path
        _expected_md5: Expected MD5 checksum
        _logger: Logger instance for logging
        
    Returns:
        bool: True if verification successful, False otherwise
    """
    try:
        if not _dest_path.exists():
            _logger.error(f"Transferred file does not exist: {_dest_path}")
            return False
            
        # Calculate MD5 of transferred file
        actual_md5 = calculate_md5(_dest_path, _logger)
        
        if actual_md5 is None:
            return False
            
        # Compare MD5 values
        if actual_md5 == _expected_md5:
            _logger.info(f"MD5 verification successful: {_dest_path.name}")
            return True
        else:
            _logger.error(f"MD5 verification failed: {_dest_path.name}")
            _logger.error(f"Expected: {_expected_md5}, Got: {actual_md5}")
            return False
            
    except Exception as e:
        _logger.error(f"MD5 verification error: {_dest_path} - {e}")
        return False


def send_a_file(_source_path: Path, _dest_path: Path, _logger: logging.Logger) -> bool:
    """
    Transfer a single file using rsync and verify MD5 checksum.
    
    Args:
        _source_path: Source file path
        _dest_path: Destination file path
        _logger: Logger instance for logging
        
    Returns:
        bool: True if transfer successful, False otherwise
        
    Raises:
        FileTransferError: If transfer fails
    """
    try:
        # Transfer file using rsync
        transfer_result = transfer_file_with_rsync(_source_path, _dest_path, _logger)
        
        if not transfer_result.success:
            return False
        
        # Verify MD5 checksum
        source_md5 = calculate_md5(_source_path, _logger)
        if source_md5 is None:
            return False
        
        return verify_file_transfer(_source_path, _dest_path, source_md5, _logger)
        
    except Exception as e:
        _logger.error(f"Error in send_a_file: {e}")
        raise FileTransferError(f"Failed to send file: {e}")


def create_order_directory(_email: str, _order_id: str, _upload_dir_path: str, _logger: logging.Logger) -> Path:
    """
    Create directory for the order.
    
    Args:
        _email: User's email address
        _order_id: Order ID
        _upload_dir_path: Base upload directory path
        _logger: Logger instance for logging
        
    Returns:
        Path: Path to the created order directory
        
    Raises:
        FileTransferError: If directory creation fails
    """
    try:
        upload_order_path = Path(_upload_dir_path) / _email / _order_id
        upload_order_path.mkdir(parents=True, exist_ok=True)
        
        _logger.info(f"Created order directory: {upload_order_path}")
        return upload_order_path
        
    except Exception as e:
        _logger.error(f"Error creating order directory: {e}")
        raise FileTransferError(f"Failed to create order directory: {e}")


def transfer_order_info(_upload_order_path: Path, _order_id: str, _project_path: str, _logger: logging.Logger) -> bool:
    """
    Transfer OrderInfo.txt file to the upload directory.
    
    Args:
        _upload_order_path: Path to upload directory
        _order_id: Order ID
        _project_path: Project base path
        _logger: Logger instance for logging
        
    Returns:
        bool: True if transfer successful or file doesn't exist, False if transfer failed
        
    Raises:
        FileTransferError: If transfer fails
    """
    try:
        order_info_dir = Path(_project_path) / _order_id
        order_info_path = order_info_dir / "OrderInfo.txt"
        
        # Check if OrderInfo.txt exists
        if not order_info_path.exists():
            _logger.warning(f"OrderInfo.txt does not exist in: {order_info_dir}, skipping OrderInfo.txt transfer")
            return True
        
        order_info_sending_path = _upload_order_path / "OrderInfo.txt"
        
        # Transfer the file
        success = send_a_file(order_info_path, order_info_sending_path, _logger)
        
        if success:
            _logger.info("OrderInfo.txt transferred successfully")
        else:
            _logger.error("OrderInfo.txt transfer failed")
        
        return success
        
    except Exception as e:
        _logger.error(f"Error transferring OrderInfo.txt: {e}")
        raise FileTransferError(f"Failed to transfer OrderInfo.txt: {e}")


def transfer_deliverable_files(_json_data: Dict[str, Any], _upload_order_path: Path, _logger: logging.Logger) -> bool:
    """
    Transfer all deliverable files based on JSON configuration.
    
    Args:
        _json_data: Parsed JSON data (already loaded and validated)
        _upload_order_path: Path to upload directory
        _logger: Logger instance for logging
        
    Returns:
        bool: True if all transfers successful, False otherwise
        
    Raises:
        FileTransferError: If transfer fails
    """
    success_count = 0
    total_count = 0
    
    try:
        # Get order ID (first key in JSON)
        order_id = list(_json_data.keys())[0]
        order_data = _json_data[order_id]
        
        _logger.info(f"Processing order: {order_id}")
        
        for sample_name, sample_data in order_data.items():
            _logger.info(f"Processing sample: {sample_name}")
            
            # Create sample directory
            sample_dir = _upload_order_path / sample_name
            sample_dir.mkdir(parents=True, exist_ok=True)
            
            # Process each file type (fastq.gz, md5, etc.)
            for file_type, file_list in sample_data.items():
                for file_info in file_list:
                    
                    if file_info['file_transfer_structure'] != 3:
                        _logger.error(f"File transfer structure is not 3: '{file_info['file_path']}'\nsFTP server requires file transfer structure 3, so Program terminated. Please check the file transfer structure in the JSON file.")
                        sys.exit(1)
                    
                    total_count += 1
                    
                    source_path = Path(file_info['file_path'])
                    file_name = source_path.name
                    dest_path = sample_dir / file_name
                    expected_md5 = file_info['md5sum']
                    
                    # Transfer file
                    transfer_result = transfer_file_with_rsync(source_path, dest_path, _logger)
                    
                    if transfer_result.success:
                        # Verify transfer
                        if verify_file_transfer(source_path, dest_path, expected_md5, _logger):
                            success_count += 1
                            _logger.info(f"Successfully transferred and verified: {file_name}")
                        else:
                            _logger.error(f"MD5 verification failed for: {file_name}")
                    else:
                        _logger.error(f"Transfer failed for: {file_name}: {transfer_result.error_message}")
        
        _logger.info(f"Transfer summary: {success_count}/{total_count} files transferred successfully")
        return success_count == total_count
        
    except Exception as e:
        error_msg = f"Error in deliverable files transfer: {e}"
        _logger.error(error_msg)
        raise FileTransferError(error_msg) 