#!/usr/bin/env python3
"""
Password Generation Script for SFTP Upload Module.

This script generates salt and hashed password for user authentication.
It follows the project's logging standards and coding conventions.
"""

import sys
import hashlib
import random
import logging
from typing import Tuple
from src.utils.logging_config import setup_logging


def generate_salt_and_hash(_password: str, _logger: logging.Logger) -> Tuple[str, str]:
    """
    Generate salt and hashed password using SHA512.
    
    Args:
        _password: Plain text password
        _logger: Logger instance for logging
        
    Returns:
        Tuple[str, str]: Tuple of (salt, hashed_password)
    """
    try:
        salt = hashlib.md5(str(random.random()).encode("ascii")).hexdigest()
        hash_value = hashlib.sha512((_password + salt).encode("ascii")).hexdigest()
        
        _logger.info("Salt and hash generated successfully")
        return salt, hash_value
        
    except Exception as e:
        _logger.error(f"Error generating salt and hash: {e}")
        raise


def main() -> int:
    """
    Main function to generate password hash.
    
    Returns:
        int: Exit code (0 for success, 1 for failure)
    """
    # Setup logging
    logger = setup_logging("make_password")
    
    try:
        # Validate command line arguments
        if len(sys.argv) != 2:
            logger.error("Invalid number of arguments")
            print("Usage: make_password.py <password>", file=sys.stderr)
            print("Will return salt and hashed password.", file=sys.stderr)
            print("Example: make_password.py test > user_id/password", file=sys.stderr)
            return 22
        
        password = sys.argv[1]
        
        # Generate salt and hash
        salt, hash_value = generate_salt_and_hash(password, logger)
        
        # Output to stdout
        print(f"{salt}")
        print(f"{hash_value}")
        
        logger.info("Password hash generated and output successfully")
        return 0
        
    except Exception as e:
        logger.error(f"Error in main function: {e}")
        return 1


if __name__ == "__main__":
    exit_code = main()
    sys.exit(exit_code)