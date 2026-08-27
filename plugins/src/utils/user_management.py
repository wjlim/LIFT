"""
User Management Utilities for SFTP Upload Module.

This module provides functions for user existence checking, password generation,
and user directory management for the SFTP upload system.
"""

import hashlib
import random
import logging
from pathlib import Path
from typing import Tuple
import pandas as pd


class UserManagementError(Exception):
    """Custom exception for user management errors."""
    pass


def check_if_user_exists(_email: str, _upload_dir_path: str, _logger: logging.Logger) -> bool:
    """
    Check if a user directory exists in the upload path.
    
    Args:
        _email: User's email address
        _upload_dir_path: Base upload directory path
        _logger: Logger instance for logging
        
    Returns:
        bool: True if user exists, False otherwise
        
    Raises:
        UserManagementError: If directory check fails
    """
    try:
        user_path = Path(_upload_dir_path) / _email
        
        if user_path.exists() and user_path.is_dir():
            _logger.info(f"User directory exists: {_email}")
            return True
        else:
            _logger.info(f"User directory does not exist: {_email}")
            return False
            
    except Exception as e:
        _logger.error(f"Error checking user existence: {e}")
        raise UserManagementError(f"Failed to check user existence: {e}")


def generate_salt_and_hash(_password: str) -> Tuple[str, str]:
    """
    Generate salt and hashed password using SHA512.
    
    Args:
        _password: Plain text password
        
    Returns:
        Tuple[str, str]: Tuple of (salt, hashed_password)
    """
    salt = hashlib.md5(str(random.random()).encode("ascii")).hexdigest()
    hash_value = hashlib.sha512((_password + salt).encode("ascii")).hexdigest()
    return salt, hash_value


def create_password_file(_user_path: Path, _password: str, _logger: logging.Logger) -> bool:
    """
    Create password file for user with salt and hashed password.
    
    Args:
        _user_path: User directory path
        _password: Plain text password
        _logger: Logger instance for logging
        
    Returns:
        bool: True if password file created successfully, False otherwise
        
    Raises:
        UserManagementError: If password file creation fails
    """
    try:
        # Create user directory if it doesn't exist
        _user_path.mkdir(parents=True, exist_ok=True)
        
        # Generate salt and hash
        salt, hash_value = generate_salt_and_hash(_password)
        
        # Create password file
        password_file = _user_path / "password"
        with open(password_file, 'w') as f:
            f.write(f"{salt}\n{hash_value}\n")
        
        _logger.info(f"Password file created: {password_file}")
        return True
        
    except Exception as e:
        _logger.error(f"Error creating password file: {e}")
        raise UserManagementError(f"Failed to create password file: {e}")


def save_user_to_csv(_email: str, _password: str, _customer_info_path: str, _logger: logging.Logger) -> bool:
    """
    Save user information to customer_info.csv file.
    
    Args:
        _email: User's email address
        _password: Plain text password
        _customer_info_path: Path to customer info CSV file
        _logger: Logger instance for logging
        
    Returns:
        bool: True if user saved successfully, False otherwise
        
    Raises:
        UserManagementError: If saving user info fails
    """
    try:
        from datetime import datetime
        
        # Create directory if it doesn't exist
        csv_path = Path(_customer_info_path)
        csv_path.parent.mkdir(parents=True, exist_ok=True)
        
        new_row = pd.DataFrame([{
        'user_email': _email, 
        'user_pw' : _password,
        'updated_date' : datetime.now().strftime("%Y-%m-%d")
        }])

        if csv_path.exists():
            user_info_df = pd.read_csv(csv_path)
            user_info_df = user_info_df[user_info_df['user_email'] != "bioinfo@example.com"]
            user_info_df = pd.concat([user_info_df, new_row], ignore_index = True)
        else:
            user_info_df = new_row
        user_info_df.to_csv(csv_path, index = False)
        
        _logger.info(f"User information saved to CSV: {_email}")
        return True
        
    except Exception as e:
        _logger.error(f"Error saving user to CSV: {e}")
        raise UserManagementError(f"Failed to save user to CSV: {e}")


def generate_initial_password(_email: str, _upload_dir_path: str, _customer_info_path: str, _logger: logging.Logger) -> str:
    """
    Generate initial password for new user and create user directory.
    
    Args:
        _email: User's email address
        _upload_dir_path: Base upload directory path
        _customer_info_path: Path to customer info CSV file
        _logger: Logger instance for logging
        
    Returns:
        str: Generated random password
        
    Raises:
        UserManagementError: If password generation fails
    """
    try:
        import secrets
        
        # Generate random password
        random_password = secrets.token_urlsafe(12)
        
        # Create user path
        user_path = Path(_upload_dir_path) / _email
        
        # Create password file
        if not create_password_file(user_path, random_password, _logger):
            raise UserManagementError("Failed to create password file")
        
        # Save to customer info CSV
        if not save_user_to_csv(_email, random_password, _customer_info_path, _logger):
            raise UserManagementError("Failed to save user to CSV")
        
        _logger.info(f"New user password generated - email: {_email}, password: {random_password}")
        return random_password
        
    except Exception as e:
        _logger.error(f"Error generating initial password: {e}")
        raise UserManagementError(f"Failed to generate initial password: {e}")


def setup_user_environment(_email: str, _upload_dir_path: str, _customer_info_path: str, _logger: logging.Logger) -> bool:
    """
    Check if user exists and generate password if needed.
    
    Args:
        _email: User's email address
        _upload_dir_path: Base upload directory path
        _customer_info_path: Path to customer info CSV file
        _logger: Logger instance for logging
        
    Returns:
        bool: True if setup successful, False otherwise
        
    Raises:
        UserManagementError: If user environment setup fails
    """
    try:
        _logger.info(f"Checking user existence: {_email}")
        
        # Check if user exists
        user_exists = check_if_user_exists(_email, _upload_dir_path, _logger)
        
        if not user_exists:
            _logger.info(f"New user detected, generating initial password")
            generate_initial_password(_email, _upload_dir_path, _customer_info_path, _logger)
        else:
            _logger.info(f"Existing user found: {_email}")
        
        return True
        
    except Exception as e:
        _logger.error(f"Error setting up user environment: {e}")
        raise UserManagementError(f"Failed to setup user environment: {e}") 