"""Pattern discovery engine for S3 prefix patterns."""

import logging
import re
from typing import List
from .models import S3Pattern, DiscoveredPrefix
from .s3_client import S3Client
from .logging_config import log_error
from .intervals import IntervalGenerator

logger = logging.getLogger(__name__)


class PatternDiscoveryEngine:
    """Engine for discovering S3 prefixes based on configured patterns."""
    
    def __init__(self, s3_client: S3Client, config=None):
        """Initialize pattern discovery engine.
        
        Args:
            s3_client: S3 client wrapper for performing S3 operations
            config: Configuration object with flat pattern settings
        """
        self.s3_client = s3_client
        self.config = config
    
    def discover_prefixes(self, pattern: S3Pattern, metrics_collector=None) -> List[DiscoveredPrefix]:
        """Discover S3 prefixes matching the given pattern.
        
        Args:
            pattern: S3Pattern configuration to discover prefixes for
            metrics_collector: Optional metrics collector for daily breakdown
            
        Returns:
            List of DiscoveredPrefix objects matching the pattern
        """
        logger.debug(f"Discovering prefixes for pattern: {pattern.pattern} (type: {pattern.pattern_type})")
        
        try:
            # First, discover prefixes using normal pattern matching
            if pattern.pattern_type == 'exact':
                discovered = self._discover_exact_prefixes(pattern)
            elif pattern.pattern_type == 'wildcard':
                discovered = self._discover_wildcard_prefixes(pattern)
            elif pattern.pattern_type == 'regex':
                discovered = self._discover_regex_prefixes(pattern)
            elif pattern.pattern_type == 'flat':
                discovered = self._discover_flat_prefixes(pattern)
                
                # If daily breakdown is enabled and we have a metrics collector, update daily metrics
                if (self.config and self.config.enable_daily_breakdown and 
                    metrics_collector and discovered):
                    self._update_daily_metrics(pattern, discovered[0], metrics_collector)
            else:
                log_error(logger, f"Unknown pattern type: {pattern.pattern_type}",
                         error_type='invalid_pattern_type', component='pattern_discovery',
                         operation='discover_prefixes', pattern=pattern.pattern, bucket=pattern.bucket)
                return []
            
            # If interval is configured, add missing data points
            if pattern.interval:
                discovered = self._add_interval_missing_data(pattern, discovered)
            
            return discovered
                
        except Exception as e:
            log_error(logger, f"Failed to discover prefixes for pattern {pattern.pattern}: {e}",
                     error_type='pattern_discovery_error', component='pattern_discovery',
                     operation='discover_prefixes', pattern=pattern.pattern, bucket=pattern.bucket,
                     exc_info=True)
            return []
    
    def _update_daily_metrics(self, pattern: S3Pattern, discovered_prefix: DiscoveredPrefix, metrics_collector) -> None:
        """Update daily breakdown metrics for any flat pattern."""
        try:
            # Get daily breakdown of files
            daily_results = self.s3_client.list_objects_by_date(
                bucket=pattern.bucket,
                prefix=discovered_prefix.prefix,
                days_back=self.config.daily_breakdown_days
            )
            
            # Update daily metrics
            metrics_collector.update_daily_metrics(pattern, discovered_prefix.prefix, daily_results)
            
            logger.debug(f"Updated daily metrics for pattern {pattern.pattern}")
            
        except Exception as e:
            log_error(logger, f"Failed to update daily metrics for pattern {pattern.pattern}: {e}",
                     error_type='daily_metrics_error', component='pattern_discovery',
                     operation='update_daily_metrics', pattern=pattern.pattern, bucket=pattern.bucket,
                     exc_info=True)
    
    def _discover_exact_prefixes(self, pattern: S3Pattern) -> List[DiscoveredPrefix]:
        """Discover prefixes for exact pattern matching.
        
        For exact patterns, we simply return the configured prefix as-is.
        
        Args:
            pattern: S3Pattern with exact pattern type
            
        Returns:
            List containing single DiscoveredPrefix for the exact pattern
        """
        logger.debug(f"Processing exact pattern: s3://{pattern.bucket}/{pattern.prefix}")
        
        # For exact patterns, return the prefix as-is
        discovered = DiscoveredPrefix(
            bucket=pattern.bucket,
            prefix=pattern.prefix,
            pattern=pattern.pattern
        )
        
        return [discovered]
    
    def _discover_wildcard_prefixes(self, pattern: S3Pattern) -> List[DiscoveredPrefix]:
        """Discover prefixes for wildcard pattern matching.
        
        Wildcard patterns use S3's common prefixes functionality to discover
        immediate subdirectories under the base prefix.
        
        Args:
            pattern: S3Pattern with wildcard pattern type
            
        Returns:
            List of DiscoveredPrefix objects for each discovered subdirectory
        """
        logger.debug(f"Processing wildcard pattern: s3://{pattern.bucket}/{pattern.prefix}*")
        
        # Use S3 common prefixes to discover subdirectories
        common_prefixes = self.s3_client.list_common_prefixes(
            bucket=pattern.bucket,
            prefix=pattern.prefix,
            delimiter='/'
        )
        
        discovered_prefixes = []
        for common_prefix in common_prefixes:
            discovered = DiscoveredPrefix(
                bucket=pattern.bucket,
                prefix=common_prefix,
                pattern=pattern.pattern
            )
            discovered_prefixes.append(discovered)
        
        logger.debug(f"Wildcard pattern discovered {len(discovered_prefixes)} prefixes")
        return discovered_prefixes
    
    def _discover_regex_prefixes(self, pattern: S3Pattern) -> List[DiscoveredPrefix]:
        """Discover prefixes for regex pattern matching.
        
        Regex patterns first discover common prefixes under the base path,
        then apply regex matching to filter the results.
        
        Args:
            pattern: S3Pattern with regex pattern type
            
        Returns:
            List of DiscoveredPrefix objects matching the regex pattern
        """
        logger.debug(f"Processing regex pattern: s3://{pattern.bucket}/{pattern.prefix}")
        
        if not pattern.regex:
            log_error(logger, f"Regex pattern missing compiled regex object: {pattern.pattern}",
                     error_type='invalid_regex_pattern', component='pattern_discovery',
                     operation='discover_regex_prefixes', pattern=pattern.pattern, bucket=pattern.bucket)
            return []
        
        # Extract base prefix for common prefix discovery
        base_prefix = self._extract_base_prefix_for_regex(pattern.prefix)
        
        logger.debug(f"Using base prefix '{base_prefix}' for regex pattern discovery")
        
        # Get common prefixes under the base prefix
        common_prefixes = self.s3_client.list_common_prefixes(
            bucket=pattern.bucket,
            prefix=base_prefix,
            delimiter='/'
        )
        
        # Apply regex matching to filter prefixes
        discovered_prefixes = []
        for common_prefix in common_prefixes:
            if pattern.regex.match(common_prefix):
                discovered = DiscoveredPrefix(
                    bucket=pattern.bucket,
                    prefix=common_prefix,
                    pattern=pattern.pattern
                )
                discovered_prefixes.append(discovered)
        
        logger.debug(f"Regex pattern matched {len(discovered_prefixes)} out of {len(common_prefixes)} prefixes")
        return discovered_prefixes
    
    def _discover_flat_prefixes(self, pattern: S3Pattern) -> List[DiscoveredPrefix]:
        """Discover prefixes for flat file pattern matching.
        
        Flat patterns handle directories that contain files directly without subdirectories.
        Can optionally create daily breakdown based on file modification dates.
        
        Args:
            pattern: S3Pattern with flat pattern type
            
        Returns:
            List of DiscoveredPrefix objects (single prefix or daily breakdown)
        """
        logger.debug(f"Processing flat pattern: s3://{pattern.bucket}/{pattern.prefix}/")
        
        try:
            # Check if daily breakdown is enabled
            if self.config and self.config.enable_daily_breakdown:
                return self._discover_flat_prefixes_with_daily_breakdown(pattern)
            else:
                return self._discover_flat_prefixes_simple(pattern)
                
        except Exception as e:
            log_error(logger, f"Failed to discover flat pattern prefixes: {e}",
                     error_type='flat_pattern_error', component='pattern_discovery',
                     operation='discover_flat_prefixes', pattern=pattern.pattern, bucket=pattern.bucket,
                     exc_info=True)
            return []
    
    def _discover_flat_prefixes_simple(self, pattern: S3Pattern) -> List[DiscoveredPrefix]:
        """Simple flat pattern discovery - returns single prefix if files exist."""
        # List a few objects to check if the prefix contains files
        response = self.s3_client.s3_client.list_objects_v2(
            Bucket=pattern.bucket,
            Prefix=pattern.prefix + '/' if not pattern.prefix.endswith('/') else pattern.prefix,
            MaxKeys=1  # We only need to know if files exist
        )
        
        # Check if any files were found
        if response.get('Contents'):
            # Files exist, return the prefix as a discovered prefix
            discovered = DiscoveredPrefix(
                bucket=pattern.bucket,
                prefix=pattern.prefix + '/' if not pattern.prefix.endswith('/') else pattern.prefix,
                pattern=pattern.pattern
            )
            logger.debug(f"Flat pattern discovered 1 prefix with files")
            return [discovered]
        else:
            logger.debug(f"Flat pattern found no files in prefix")
            return []
    
    def _discover_flat_prefixes_with_daily_breakdown(self, pattern: S3Pattern) -> List[DiscoveredPrefix]:
        """Flat pattern discovery with daily breakdown - returns single prefix but updates daily metrics."""
        # For daily breakdown, we still return the single prefix but the daily metrics
        # will be updated separately in _update_flat_daily_metrics
        return self._discover_flat_prefixes_simple(pattern)
    
    def _extract_base_prefix_for_regex(self, regex_pattern: str) -> str:
        """Extract base prefix from regex pattern for common prefix discovery.
        
        This method extracts the literal prefix part before any regex metacharacters
        to use as the base for S3 common prefix listing.
        
        Args:
            regex_pattern: The regex pattern string
            
        Returns:
            Base prefix string without regex metacharacters
        """
        # Find the first regex metacharacter
        regex_chars = ['.', '+', '?', '[', ']', '(', ')', '{', '}', '^', '$', '*']
        
        base_prefix = ""
        for i, char in enumerate(regex_pattern):
            if char in regex_chars:
                # Found first regex character, use everything before it
                base_prefix = regex_pattern[:i]
                break
        else:
            # No regex characters found, use entire pattern
            base_prefix = regex_pattern
        
        # Ensure we end at a directory boundary for common prefix listing
        if base_prefix and not base_prefix.endswith('/'):
            # Find the last '/' to get the directory prefix
            last_slash = base_prefix.rfind('/')
            if last_slash >= 0:
                base_prefix = base_prefix[:last_slash + 1]
            else:
                # No slash found, use empty prefix
                base_prefix = ""
        
        return base_prefix
    
    def _add_interval_missing_data(self, pattern: S3Pattern, discovered_prefixes: List[DiscoveredPrefix]) -> List[DiscoveredPrefix]:
        """Add missing data points based on interval configuration.
        
        Args:
            pattern: S3Pattern with interval configuration
            discovered_prefixes: List of actually discovered prefixes
            
        Returns:
            List of DiscoveredPrefix objects including missing data points
        """
        if not pattern.interval:
            return discovered_prefixes
            
        try:
            interval_generator = IntervalGenerator(pattern.interval, pattern.interval_lookback)
            
            # Extract discovered prefix strings for comparison
            discovered_prefix_strings = [dp.prefix for dp in discovered_prefixes]
            
            # Check if we should generate missing data
            if not interval_generator.should_generate_missing_data(discovered_prefix_strings):
                logger.debug(f"No missing data detected for pattern {pattern.pattern}")
                return discovered_prefixes
            
            # Generate expected prefixes based on interval
            base_prefix = self._extract_base_prefix_for_interval(pattern)
            expected_prefixes = interval_generator.generate_date_based_prefixes(base_prefix)
            
            # Create a set of discovered prefixes for quick lookup
            discovered_set = set(discovered_prefix_strings)
            
            # Add missing prefixes as missing data points
            result_prefixes = list(discovered_prefixes)  # Start with actual discovered prefixes
            
            for expected_prefix in expected_prefixes:
                if expected_prefix not in discovered_set:
                    # This is a missing data point
                    missing_prefix = DiscoveredPrefix(
                        bucket=pattern.bucket,
                        prefix=expected_prefix,
                        pattern=pattern.pattern,
                        is_missing_data=True
                    )
                    result_prefixes.append(missing_prefix)
                    logger.debug(f"Added missing data point: {expected_prefix}")
            
            logger.info(f"Pattern {pattern.pattern}: added {len(result_prefixes) - len(discovered_prefixes)} missing data points")
            return result_prefixes
            
        except Exception as e:
            log_error(logger, f"Failed to add interval missing data for pattern {pattern.pattern}: {e}",
                     error_type='interval_missing_data_error', component='pattern_discovery',
                     operation='add_interval_missing_data', pattern=pattern.pattern, bucket=pattern.bucket,
                     exc_info=True)
            # Return original prefixes on error
            return discovered_prefixes
    
    def _extract_base_prefix_for_interval(self, pattern: S3Pattern) -> str:
        """Extract base prefix for interval-based prefix generation.
        
        For patterns like 's3://bucket/providers/sfr_by_type/type=TVS/date=.*/',
        this extracts 'providers/sfr_by_type/type=TVS/' as the base.
        
        Args:
            pattern: S3Pattern to extract base prefix from
            
        Returns:
            Base prefix string for interval generation
        """
        prefix = pattern.prefix
        
        # Look for date-related patterns and remove them
        # Remove patterns like 'date=.*' or 'date=\d{4}-\d{2}-\d{2}'
        date_patterns = [
            r'/date=[^/]*',
            r'/datetime=[^/]*',
            r'/year=[^/]*/month=[^/]*/day=[^/]*',
            r'/\d{4}-\d{2}-\d{2}[^/]*',
            r'/\d{4}/\d{2}/\d{2}[^/]*'
        ]
        
        base_prefix = prefix
        for date_pattern in date_patterns:
            base_prefix = re.sub(date_pattern, '', base_prefix)
        
        # Ensure it ends with a slash for proper prefix generation
        if base_prefix and not base_prefix.endswith('/'):
            base_prefix += '/'
        
        return base_prefix


def parse_pattern_type(pattern_str: str) -> str:
    """Parse pattern string to determine pattern type.
    
    Args:
        pattern_str: Pattern string like 's3://bucket/prefix/*'
        
    Returns:
        Pattern type: 'exact', 'wildcard', or 'regex'
    """
    if not pattern_str.startswith('s3://'):
        raise ValueError(f"Pattern must start with 's3://': {pattern_str}")
    
    # Extract prefix part after bucket
    path = pattern_str[5:]  # Remove 's3://'
    parts = path.split('/', 1)
    prefix = parts[1] if len(parts) > 1 else ''
    
    # Check for wildcard pattern (contains * but no regex metacharacters)
    if '*' in prefix and not any(char in prefix for char in ['.', '+', '?', '[', ']', '(', ')', '{', '}', '^', '$']):
        # Check if this is a flat pattern (ends with /* indicating flat file structure)
        if prefix.endswith('/*'):
            return 'flat'
        else:
            return 'wildcard'
    
    # Check for regex pattern (contains regex metacharacters)
    elif any(char in prefix for char in ['.', '+', '?', '[', ']', '(', ')', '{', '}', '^', '$']):
        return 'regex'
    
    # Default to exact pattern
    else:
        return 'exact'


def validate_pattern(pattern_str: str) -> None:
    """Validate that a pattern string is properly formatted.
    
    Args:
        pattern_str: Pattern string to validate
        
    Raises:
        ValueError: If pattern is invalid
    """
    if not pattern_str:
        raise ValueError("Pattern cannot be empty")
    
    if not pattern_str.startswith('s3://'):
        raise ValueError(f"Pattern must start with 's3://': {pattern_str}")
    
    # Extract bucket and prefix
    path = pattern_str[5:]  # Remove 's3://'
    if not path:
        raise ValueError("Pattern must include bucket name")
    
    parts = path.split('/', 1)
    bucket = parts[0]
    
    if not bucket:
        raise ValueError("Bucket name cannot be empty")
    
    # Validate bucket name format (basic validation)
    if not re.match(r'^[a-z0-9][a-z0-9\-]*[a-z0-9]$|^[a-z0-9]$', bucket):
        raise ValueError(f"Invalid bucket name format: {bucket}")
    
    # If regex pattern, validate regex syntax
    pattern_type = parse_pattern_type(pattern_str)
    if pattern_type == 'regex':
        prefix = parts[1] if len(parts) > 1 else ''
        try:
            re.compile(prefix)
        except re.error as e:
            raise ValueError(f"Invalid regex pattern '{prefix}': {e}")