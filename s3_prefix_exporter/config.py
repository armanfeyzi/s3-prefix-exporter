"""Configuration loading and management."""

import os
import yaml
from typing import Dict
from .models import Config, S3Pattern
from .intervals import parse_interval_config
import logging

logger = logging.getLogger(__name__)


def load_config(config_path: str = None) -> Config:
    """Load configuration from YAML file and environment variables.
    
    Args:
        config_path: Path to YAML configuration file. If None, looks for CONFIG_FILE env var.
        
    Returns:
        Config object with loaded configuration.
        
    Raises:
        FileNotFoundError: If config file is not found.
        ValueError: If configuration is invalid.
    """
    # Determine config file path
    if config_path is None:
        config_path = os.getenv('CONFIG_FILE', 'config.yaml')
    
    # Load YAML configuration
    try:
        with open(config_path, 'r') as f:
            yaml_config = yaml.safe_load(f) or {}
    except FileNotFoundError:
        logger.warning(f"Config file {config_path} not found, using environment variables only")
        yaml_config = {}
    except yaml.YAMLError as e:
        raise ValueError(f"Invalid YAML in config file {config_path}: {e}")
    
    # Parse patterns
    patterns = []
    pattern_configs = yaml_config.get('patterns', [])
    
    # Also check for patterns in environment variable
    env_patterns = os.getenv('S3_PATTERNS')
    if env_patterns:
        # Split by comma and add to pattern configs
        for pattern_str in env_patterns.split(','):
            pattern_str = pattern_str.strip()
            if pattern_str:
                pattern_configs.append({'pattern': pattern_str})
    
    if not pattern_configs:
        raise ValueError("No patterns configured. Set patterns in config file or S3_PATTERNS environment variable")
    
    for pattern_config in pattern_configs:
        if isinstance(pattern_config, str):
            # Simple string pattern
            pattern = S3Pattern.from_pattern_string(pattern_config)
        elif isinstance(pattern_config, dict):
            # Dictionary with pattern key and optional interval settings
            pattern_str = pattern_config.get('pattern')
            if not pattern_str:
                raise ValueError("Pattern configuration must have 'pattern' key")
            
            # Parse interval configuration
            interval, interval_lookback = parse_interval_config(pattern_config)
            
            # Create pattern with interval settings
            pattern = S3Pattern.from_pattern_string(pattern_str)
            pattern.interval = interval
            pattern.interval_lookback = interval_lookback
        else:
            raise ValueError(f"Invalid pattern configuration: {pattern_config}")
        
        patterns.append(pattern)
    
    # Build config with environment variable overrides
    config = Config(
        patterns=patterns,
        cache_ttl=_get_env_int('CACHE_TTL', yaml_config.get('cache_ttl', 300)),
        poll_interval=_get_env_int('POLL_INTERVAL', yaml_config.get('poll_interval', 600)),
        mode=os.getenv('MODE', yaml_config.get('mode', 'poller')),
        max_prefixes_per_pattern=_get_env_int('MAX_PREFIXES_PER_PATTERN', 
                                            yaml_config.get('max_prefixes_per_pattern', 200)),
        aws_region=os.getenv('AWS_REGION', yaml_config.get('aws_region')),
        log_level=os.getenv('LOG_LEVEL', yaml_config.get('log_level', 'INFO')),
        port=_get_env_int('PORT', yaml_config.get('port', 8080)),
        enable_daily_breakdown=_get_env_bool('ENABLE_DAILY_BREAKDOWN', yaml_config.get('enable_daily_breakdown', False)),
        daily_breakdown_days=_get_env_int('DAILY_BREAKDOWN_DAYS', yaml_config.get('daily_breakdown_days', 30))
    )
    
    # Validate configuration
    _validate_config(config)
    
    return config


def _get_env_int(env_var: str, default: int) -> int:
    """Get integer value from environment variable with fallback to default."""
    value = os.getenv(env_var)
    if value is None:
        return default
    try:
        return int(value)
    except ValueError:
        logger.warning(f"Invalid integer value for {env_var}: {value}, using default {default}")
        return default


def _get_env_bool(env_var: str, default: bool) -> bool:
    """Get boolean value from environment variable with fallback to default."""
    value = os.getenv(env_var)
    if value is None:
        return default
    return value.lower() in ('true', '1', 'yes', 'on')


def _validate_config(config: Config) -> None:
    """Validate configuration values.
    
    Args:
        config: Configuration to validate.
        
    Raises:
        ValueError: If configuration is invalid.
    """
    if not config.patterns:
        raise ValueError("At least one pattern must be configured")
    
    if config.cache_ttl < 0:
        raise ValueError("cache_ttl must be non-negative")
    
    if config.poll_interval < 0:
        raise ValueError("poll_interval must be non-negative")
    
    if config.mode not in ['poller', 'probe']:
        raise ValueError("mode must be 'poller' or 'probe'")
    
    if config.max_prefixes_per_pattern < 1:
        raise ValueError("max_prefixes_per_pattern must be at least 1")
    
    if config.port < 1 or config.port > 65535:
        raise ValueError("port must be between 1 and 65535")
    
    # Validate log level
    valid_log_levels = ['DEBUG', 'INFO', 'WARNING', 'ERROR', 'CRITICAL']
    if config.log_level.upper() not in valid_log_levels:
        raise ValueError(f"log_level must be one of: {valid_log_levels}")