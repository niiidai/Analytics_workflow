import logging
import os
from datetime import datetime

class Logger:
    """Logging utility class"""
    
    def __init__(self, name, log_dir='logs'):
        """Initializes the logger
        
        Args:
            name: Name of the logger
            log_dir: Directory for log files
        """
        # Ensure the log directory exists
        if not os.path.exists(log_dir):
            os.makedirs(log_dir)
        
        # Configure the logger
        self.logger = logging.getLogger(name)
        self.logger.setLevel(logging.INFO)
        
        # Remove existing handlers to avoid duplicate logs
        if self.logger.handlers:
            self.logger.handlers = []
        
        # Create a console handler
        console_handler = logging.StreamHandler()
        console_handler.setLevel(logging.INFO)
        
        # Create a file handler
        log_file = os.path.join(log_dir, f"{name}_{datetime.now().strftime('%Y%m%d')}.log")
        file_handler = logging.FileHandler(log_file)
        file_handler.setLevel(logging.INFO)
        
        # Set the log format
        formatter = logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s')
        console_handler.setFormatter(formatter)
        file_handler.setFormatter(formatter)
        
        # Add the handlers
        self.logger.addHandler(console_handler)
        self.logger.addHandler(file_handler)
    
    def info(self, message):
        """Logs an INFO level message"""
        self.logger.info(message)
    
    def warning(self, message):
        """Logs a WARNING level message"""
        self.logger.warning(message)
    
    def error(self, message):
        """Logs an ERROR level message"""
        self.logger.error(message)
    
    def debug(self, message):
        """Logs a DEBUG level message"""
        self.logger.debug(message)