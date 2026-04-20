"""Data models for S3 Prefix Exporter."""

from dataclasses import dataclass
from typing import List, Optional, Pattern
import re


@dataclass
class S3Pattern:
    """Configuration for an S3 pattern to monitor."""
    pattern: str
    bucket: str
    prefix: str
    pattern_type: str  # 'exact', 'wildcard', 'regex', 'flat'
    regex: Optional[Pattern] = None
    interval: Optional[str] = None  # Time interval for missing data handling (e.g., '1d', '1h', '1w')
    interval_lookback: int = 7  # Number of intervals to look back for missing data
    
    @classmethod
    def from_pattern_string(cls, pattern: str) -> 'S3Pattern':
        """Create S3Pattern from a pattern string like 's3://bucket/prefix/*'."""
        if not pattern.startswith('s3://'):
            raise ValueError(f"Pattern must start with 's3://': {pattern}")
        
        # Remove s3:// prefix
        path = pattern[5:]
        
        # Find first slash to separate bucket from prefix
        slash_index = path.find('/')
        if slash_index == -1:
            # No slash found, entire path is bucket
            bucket = path
            prefix = ''
        else:
            bucket = path[:slash_index]
            prefix = path[slash_index + 1:]  # Skip the slash
        
        # Determine pattern type
        if '*' in prefix and not any(char in prefix for char in ['.', '+', '?', '[', ']', '(', ')', '{', '}', '^', '$']):
            # Check if this is a flat pattern (ends with /* indicating flat file structure)
            if prefix.endswith('/*'):
                pattern_type = 'flat'
                # Remove trailing /* for prefix
                prefix = prefix[:-2]
            else:
                pattern_type = 'wildcard'
                # Remove trailing * for prefix
                prefix = prefix.rstrip('*')
        elif any(char in prefix for char in ['.', '+', '?', '[', ']', '(', ')', '{', '}', '^', '$']):
            pattern_type = 'regex'
            # Compile regex pattern - match full prefix path
            regex_obj = re.compile(prefix)
            return cls(pattern, bucket, prefix, pattern_type, regex_obj)
        else:
            pattern_type = 'exact'
        
        return cls(pattern, bucket, prefix, pattern_type)


@dataclass
class Config:
    """Main configuration for the S3 Prefix Exporter."""
    patterns: List[S3Pattern]
    cache_ttl: int = 300  # 5 minutes
    poll_interval: int = 600  # 10 minutes
    mode: str = 'poller'  # 'poller' or 'probe'
    max_prefixes_per_pattern: int = 200
    aws_region: Optional[str] = None
    log_level: str = 'INFO'
    port: int = 8080
    enable_daily_breakdown: bool = False  # Enable daily breakdown for flat patterns
    daily_breakdown_days: int = 30  # Number of days to analyze for daily breakdown


@dataclass
class S3ListResult:
    """Result of listing objects in an S3 prefix."""
    file_count: int
    total_size_bytes: int
    last_modified_timestamp: float
    expected_file_present: bool
    error: Optional[str] = None


@dataclass
class DiscoveredPrefix:
    """A discovered S3 prefix from pattern matching."""
    bucket: str
    prefix: str
    pattern: str  # Original pattern that discovered this prefix
    is_missing_data: bool = False  # True if this represents missing data (should return 0 metrics)