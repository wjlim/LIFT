#!/usr/bin/env python3

import sys
import json
import logging
import argparse
from pathlib import Path
from typing import Dict, Any, Optional

# Import utility modules (src.utils = plugins/src/utils)
from src.utils.logging_config import setup_logging
from src.utils.validation import validate_environment, validate_input_paths, validate_json_structure, validate_file_paths
from src.utils.user_management import setup_user_environment, UserManagementError
from src.utils.file_transfer import (
    create_order_directory, 
    transfer_order_info,
    transfer_deliverable_files,
    FileTransferError
)


class SFTPUploadError(Exception):
    """Custom exception for SFTP upload errors."""
    pass


def load_configuration() -> Dict[str, str]:
    """
    Load configuration settings.
    
    Returns:
        Dict[str, str]: Configuration dictionary
        
    Raises:
        SFTPUploadError: If configuration loading fails
    """
    config = {
        'UPLOAD_DIR_PATH': "/local/customer_new/Files",
        'PROJECT_PATH': "/data/shared/Analysis/Project",
        'CUSTOMER_INFO_PATH': "/local/customer_new/account_info/customer_info.csv"
    }
    return config


def load_json_data(_json_file_path: Path, _logger: logging.Logger) -> Dict[str, Any]:
    """
    Load and parse JSON configuration file.
    
    Args:
        _json_file_path: Path to JSON configuration file
        _logger: Logger instance for logging
        
    Returns:
        Dict[str, Any]: Parsed JSON data
        
    Raises:
        SFTPUploadError: If JSON loading fails
    """
    try:
        with open(_json_file_path, 'r') as f:
            json_data = json.load(f)
        
        _logger.info(f"JSON data loaded successfully from: {_json_file_path}")
        return json_data
        
    except FileNotFoundError:
        error_msg = f"JSON file not found: {_json_file_path}"
        _logger.error(error_msg)
        raise SFTPUploadError(error_msg)
    except json.JSONDecodeError as e:
        error_msg = f"Invalid JSON format in {_json_file_path}: {e}"
        _logger.error(error_msg)
        raise SFTPUploadError(error_msg)
    except Exception as e:
        error_msg = f"Error loading JSON file {_json_file_path}: {e}"
        _logger.error(error_msg)
        raise SFTPUploadError(error_msg)


def main(_email: str, _order_id: str, _json_file_path: str) -> int:
    """
    Main function to orchestrate the complete SFTP upload process.
    
    Args:
        _email: User's email address
        _order_id: Order ID
        _json_file_path: Path to JSON file
        
    Returns:
        int: Exit code (0 for success, 1 for failure)
    """
    # Get script directory
    script_dir = Path(__file__).parent.absolute()
    
    # Setup logging
    logger = setup_logging("sftp_upload")
    
    try:
        json_file_path = Path(_json_file_path)
        
        logger.info("Starting SFTP upload process")
        logger.info(f"User email: {_email}")
        logger.info(f"Order ID: {_order_id}")
        logger.info(f"JSON file path: {json_file_path}")
        
        # Load configuration
        config = load_configuration()
        
        # Validate environment
        if not validate_environment(script_dir, logger):
            logger.error("Environment validation failed")
            return 1
        
        # Setup user environment
        try:
            setup_user_environment(_email, config['UPLOAD_DIR_PATH'], config['CUSTOMER_INFO_PATH'], logger)
        except UserManagementError as e:
            logger.error(f"User environment setup failed: {e}")
            return 1
        
        # Create order directory
        try:
            upload_order_path = create_order_directory(_email, _order_id, config['UPLOAD_DIR_PATH'], logger)
        except FileTransferError as e:
            logger.error(f"Order directory creation failed: {e}")
            return 1
        
        # Transfer OrderInfo.txt
        try:
            if not transfer_order_info(upload_order_path, _order_id, config['PROJECT_PATH'], logger):
                logger.error("OrderInfo.txt transfer failed")
                return 1
        except FileTransferError as e:
            logger.error(f"OrderInfo.txt transfer failed: {e}")
            return 1
        
        # Validate input paths, load and validate JSON data once
        try:
            # Validate input paths
            validate_input_paths(json_file_path, upload_order_path, logger)
            
            # Load JSON data
            json_data = load_json_data(json_file_path, logger)
            
            # Validate JSON structure
            ###########################################################################
            # `validate_json_structure` function will need to be changed if config JSON file is modified!
            ###########################################################################
            validate_json_structure(json_data, logger)
            
            # Validate file paths
            ###########################################################################
            # `validate_file_paths` function will need to be changed if config JSON file is modified!
            ###########################################################################
            validate_file_paths(json_data, logger)
            
        except Exception as e:
            logger.error(f"Validation or JSON loading failed: {e}")
            return 1
        
        # Transfer deliverable files using already loaded and validated JSON data
        try:
            if not transfer_deliverable_files(json_data, upload_order_path, logger):
                logger.error("Deliverable files transfer failed")
                return 1
        except FileTransferError as e:
            logger.error(f"Deliverable files transfer failed: {e}")
            return 1
        
        logger.info(f"SFTP upload process completed successfully for order: {_order_id}")
        return 0
        
    except Exception as e:
        logger.error(f"Unexpected error in main function: {e}")
        return 1


def parse_arguments() -> argparse.Namespace:
    """
    Parse command line arguments using argparse.
    
    Returns:
        argparse.Namespace: Parsed arguments
        
    Raises:
        SystemExit: If argument parsing fails
    """
    parser = argparse.ArgumentParser(
        description="SFTP Upload Script for LIMSync Data Transfer Module",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python sftp_upload.py --email "user@example.com" --order-id "AN00000005" --json-file "AN00000005/delivery_script_input.json"
  python sftp_upload.py -e "user@example.com" -i "AN00000005" -j "AN00000005/delivery_script_input.json"
        """
    )
    
    parser.add_argument(
        "--email", "-e",
        required=True,
        help="User's email address"
    )
    
    parser.add_argument(
        "--order-id", "-i",
        required=True,
        help="Order ID"
    )
    
    parser.add_argument(
        "--json-file", "-j",
        required=True,
        help="Path to JSON configuration file"
    )
    
    parser.add_argument(
        "--verbose", "-v",
        action="store_true",
        help="Enable verbose logging"
    )
    
    return parser.parse_args()


if __name__ == "__main__":
    try:
        # Parse command line arguments
        args = parse_arguments()
        
        # Setup logging with appropriate level
        log_level = logging.DEBUG if args.verbose else logging.INFO
        logger = setup_logging("sftp_upload")
        logger.setLevel(log_level)
        
        # Execute main function
        exit_code = main(args.email, args.order_id, args.json_file)
        sys.exit(exit_code)
        
    except KeyboardInterrupt:
        print("\nOperation cancelled by user", file=sys.stderr)
        sys.exit(1)
    except Exception as e:
        print(f"Unexpected error: {e}", file=sys.stderr)
        sys.exit(1)
