"""Prometheus metrics collection and aggregation for S3 Prefix Exporter."""

import logging
import time
from typing import Dict, List, Set
from prometheus_client import Gauge, Histogram, Counter, CollectorRegistry, REGISTRY
from .models import S3ListResult, DiscoveredPrefix, S3Pattern

logger = logging.getLogger(__name__)


class MetricsCollector:
    """Collects and manages Prometheus metrics for S3 prefix monitoring."""
    
    def __init__(self, max_prefixes_per_pattern: int = 200, registry: CollectorRegistry = REGISTRY):
        """Initialize metrics collector with cardinality control.
        
        Args:
            max_prefixes_per_pattern: Maximum number of prefixes to expose per pattern
            registry: Prometheus registry to use for metrics
        """
        self.max_prefixes_per_pattern = max_prefixes_per_pattern
        self.registry = registry
        self._tracked_prefixes: Dict[str, Set[str]] = {}  # pattern -> set of prefix keys
        
        # Core S3 prefix metrics
        self.s3_prefix_file_count = Gauge(
            's3_prefix_file_count',
            'Number of files in S3 prefix',
            ['bucket', 'pattern', 'prefix'],
            registry=registry
        )
        
        self.s3_prefix_total_size_bytes = Gauge(
            's3_prefix_total_size_bytes', 
            'Total size of files in S3 prefix in bytes',
            ['bucket', 'pattern', 'prefix'],
            registry=registry
        )
        
        self.s3_prefix_last_object_timestamp_seconds = Gauge(
            's3_prefix_last_object_timestamp_seconds',
            'Timestamp of the most recently modified object in prefix',
            ['bucket', 'pattern', 'prefix'], 
            registry=registry
        )
        
        self.s3_prefix_expected_status = Gauge(
            's3_prefix_expected_status',
            'Whether expected files are present in prefix (1=present, 0=absent)',
            ['bucket', 'pattern', 'prefix'],
            registry=registry
        )
        
        # Daily breakdown metrics for any flat patterns
        self.s3_prefix_daily_file_count = Gauge(
            's3_prefix_daily_file_count',
            'Number of files added to S3 prefix per day based on modification date',
            ['bucket', 'pattern', 'prefix', 'date'],
            registry=registry
        )
        
        self.s3_prefix_daily_size_bytes = Gauge(
            's3_prefix_daily_size_bytes',
            'Total size of files added to S3 prefix per day based on modification date',
            ['bucket', 'pattern', 'prefix', 'date'],
            registry=registry
        )
        
        # S3 operation metrics
        self.s3_list_duration_seconds = Histogram(
            's3_list_duration_seconds',
            'Duration of S3 list operations in seconds',
            ['bucket', 'pattern'],
            registry=registry
        )
        
        self.s3_list_success = Gauge(
            's3_list_success',
            'Success status of S3 list operations (1=success, 0=failure)',
            ['bucket', 'pattern'],
            registry=registry
        )
        
        # Exporter internal metrics
        self.exporter_errors_total = Counter(
            'exporter_errors_total',
            'Total number of exporter errors',
            ['error_type', 'component'],
            registry=registry
        )
        
        self.exporter_s3_errors_total = Counter(
            'exporter_s3_errors_total',
            'Total number of S3-specific errors',
            ['error_type', 'error_code', 'bucket'],
            registry=registry
        )
        
        self.exporter_pattern_errors_total = Counter(
            'exporter_pattern_errors_total',
            'Total number of pattern processing errors',
            ['error_type', 'pattern'],
            registry=registry
        )
        
        self.exporter_cache_errors_total = Counter(
            'exporter_cache_errors_total',
            'Total number of cache-related errors',
            ['error_type'],
            registry=registry
        )
        
        self.exporter_http_errors_total = Counter(
            'exporter_http_errors_total',
            'Total number of HTTP server errors',
            ['error_type', 'endpoint'],
            registry=registry
        )
        
        self.exporter_scrape_success = Gauge(
            'exporter_scrape_success',
            'Success status of last scrape operation (1=success, 0=failure)',
            registry=registry
        )
        
        self.exporter_scrape_duration_seconds = Histogram(
            'exporter_scrape_duration_seconds',
            'Duration of scrape operations in seconds',
            registry=registry
        )
        
        self.exporter_discovered_prefixes_total = Gauge(
            'exporter_discovered_prefixes_total',
            'Total number of prefixes discovered per pattern',
            ['bucket', 'pattern'],
            registry=registry
        )
        
        self.exporter_cardinality_limit_hit = Counter(
            'exporter_cardinality_limit_hit_total',
            'Number of times cardinality limit was hit per pattern',
            ['bucket', 'pattern'],
            registry=registry
        )

    def update_metrics(self, pattern: S3Pattern, discovered_prefixes: List[DiscoveredPrefix], 
                      results: Dict[str, S3ListResult]) -> None:
        """Update metrics for a pattern with discovered prefixes and their results.
        
        Args:
            pattern: The S3Pattern that was processed
            discovered_prefixes: List of prefixes discovered for this pattern
            results: Dictionary mapping prefix keys to S3ListResult objects
        """
        pattern_key = pattern.pattern
        bucket = pattern.bucket
        
        # Apply cardinality control
        controlled_prefixes = self._apply_cardinality_control(
            pattern, discovered_prefixes, results
        )
        
        # Track current prefixes for this pattern
        current_prefix_keys = set()
        
        # Update metrics for each controlled prefix
        for discovered_prefix in controlled_prefixes:
            prefix_key = f"{discovered_prefix.bucket}:{discovered_prefix.prefix}"
            current_prefix_keys.add(prefix_key)
            
            result = results.get(prefix_key)
            if result is None:
                logger.warning(f"No result found for prefix {prefix_key}")
                self.record_error('missing_result', 'metrics_collector')
                continue
                
            labels = {
                'bucket': discovered_prefix.bucket,
                'pattern': pattern_key,
                'prefix': discovered_prefix.prefix
            }
            
            # Update core metrics
            if result.error is None:
                self.s3_prefix_file_count.labels(**labels).set(result.file_count)
                self.s3_prefix_total_size_bytes.labels(**labels).set(result.total_size_bytes)
                self.s3_prefix_last_object_timestamp_seconds.labels(**labels).set(
                    result.last_modified_timestamp
                )
                # Use our logic to determine expected file presence
                expected_present = self.determine_expected_file_present(result)
                self.s3_prefix_expected_status.labels(**labels).set(
                    1 if expected_present else 0
                )
                
                # Update success metric
                self.s3_list_success.labels(bucket=bucket, pattern=pattern_key).set(1)
            else:
                # On error, set success to 0 but keep existing metric values
                self.s3_list_success.labels(bucket=bucket, pattern=pattern_key).set(0)
                self.record_s3_error('s3_list_error', 'unknown', bucket)
        
        # Update discovery metrics
        self.exporter_discovered_prefixes_total.labels(
            bucket=bucket, pattern=pattern_key
        ).set(len(discovered_prefixes))
        
        # Clean up metrics for prefixes no longer discovered
        self._cleanup_stale_metrics(pattern_key, current_prefix_keys)
        
        # Update tracked prefixes
        self._tracked_prefixes[pattern_key] = current_prefix_keys

    def _apply_cardinality_control(self, pattern: S3Pattern, discovered_prefixes: List[DiscoveredPrefix],
                                 results: Dict[str, S3ListResult]) -> List[DiscoveredPrefix]:
        """Apply cardinality control to limit the number of exposed prefixes.
        
        Args:
            pattern: The S3Pattern being processed
            discovered_prefixes: All discovered prefixes
            results: Results for each prefix
            
        Returns:
            List of prefixes to expose (limited by cardinality control)
        """
        if len(discovered_prefixes) <= self.max_prefixes_per_pattern:
            return discovered_prefixes
        
        # Log cardinality limit hit
        self.exporter_cardinality_limit_hit.labels(
            bucket=pattern.bucket, pattern=pattern.pattern
        ).inc()
        
        logger.warning(
            f"Cardinality limit hit for pattern {pattern.pattern}: "
            f"{len(discovered_prefixes)} prefixes discovered, limiting to {self.max_prefixes_per_pattern}"
        )
        
        # Sort by last modified timestamp (most recent first) and take the top N
        def get_last_modified(prefix: DiscoveredPrefix) -> float:
            prefix_key = f"{prefix.bucket}:{prefix.prefix}"
            result = results.get(prefix_key)
            return result.last_modified_timestamp if result and result.error is None else 0.0
        
        sorted_prefixes = sorted(discovered_prefixes, key=get_last_modified, reverse=True)
        return sorted_prefixes[:self.max_prefixes_per_pattern]

    def _cleanup_stale_metrics(self, pattern_key: str, current_prefix_keys: Set[str]) -> None:
        """Clean up metrics for prefixes that are no longer discovered.
        
        Args:
            pattern_key: The pattern identifier
            current_prefix_keys: Set of currently active prefix keys
        """
        if pattern_key not in self._tracked_prefixes:
            return
            
        stale_prefix_keys = self._tracked_prefixes[pattern_key] - current_prefix_keys
        
        for stale_key in stale_prefix_keys:
            try:
                # Parse bucket and prefix from key
                bucket, prefix = stale_key.split(':', 1)
                labels = {'bucket': bucket, 'pattern': pattern_key, 'prefix': prefix}
                
                # Remove metrics for stale prefix
                self.s3_prefix_file_count.remove(*labels.values())
                self.s3_prefix_total_size_bytes.remove(*labels.values())
                self.s3_prefix_last_object_timestamp_seconds.remove(*labels.values())
                self.s3_prefix_expected_status.remove(*labels.values())
                
                logger.debug(f"Cleaned up metrics for stale prefix: {stale_key}")
                
            except (ValueError, KeyError) as e:
                logger.warning(f"Failed to clean up metrics for stale prefix {stale_key}: {e}")
                self.record_error('metrics_cleanup_error', 'metrics_collector')

    def record_s3_operation_duration(self, bucket: str, pattern: str, duration: float) -> None:
        """Record the duration of an S3 operation.
        
        Args:
            bucket: S3 bucket name
            pattern: Pattern identifier
            duration: Operation duration in seconds
        """
        self.s3_list_duration_seconds.labels(bucket=bucket, pattern=pattern).observe(duration)

    def record_scrape_success(self, success: bool) -> None:
        """Record the success status of a scrape operation.
        
        Args:
            success: Whether the scrape was successful
        """
        self.exporter_scrape_success.set(1 if success else 0)

    def record_scrape_duration(self, duration: float) -> None:
        """Record the duration of a scrape operation.
        
        Args:
            duration: Scrape duration in seconds
        """
        self.exporter_scrape_duration_seconds.observe(duration)

    def record_error(self, error_type: str, component: str = 'unknown') -> None:
        """Record an error occurrence.
        
        Args:
            error_type: Type of error that occurred
            component: Component where error occurred
        """
        self.exporter_errors_total.labels(error_type=error_type, component=component).inc()
    
    def record_s3_error(self, error_type: str, error_code: str, bucket: str) -> None:
        """Record an S3-specific error occurrence.
        
        Args:
            error_type: Type of S3 error that occurred
            error_code: Specific AWS error code
            bucket: S3 bucket where error occurred
        """
        self.exporter_s3_errors_total.labels(
            error_type=error_type, 
            error_code=error_code, 
            bucket=bucket
        ).inc()
    
    def record_pattern_error(self, error_type: str, pattern: str) -> None:
        """Record a pattern processing error.
        
        Args:
            error_type: Type of pattern error that occurred
            pattern: Pattern that caused the error
        """
        self.exporter_pattern_errors_total.labels(
            error_type=error_type,
            pattern=pattern
        ).inc()
    
    def record_cache_error(self, error_type: str) -> None:
        """Record a cache-related error.
        
        Args:
            error_type: Type of cache error that occurred
        """
        self.exporter_cache_errors_total.labels(error_type=error_type).inc()
    
    def record_http_error(self, error_type: str, endpoint: str) -> None:
        """Record an HTTP server error.
        
        Args:
            error_type: Type of HTTP error that occurred
            endpoint: HTTP endpoint where error occurred
        """
        self.exporter_http_errors_total.labels(
            error_type=error_type,
            endpoint=endpoint
        ).inc()

    def determine_expected_file_present(self, result: S3ListResult) -> bool:
        """Determine if expected files are present based on the S3ListResult.
        
        This is a simple heuristic that considers files present if:
        - There are any files in the prefix (file_count > 0)
        - The files are reasonably recent (within last 7 days)
        
        Args:
            result: S3ListResult to evaluate
            
        Returns:
            True if expected files are present, False otherwise
        """
        if result.error is not None or result.file_count == 0:
            return False
            
        # Consider files present if there are any files and they're recent
        current_time = time.time()
        seven_days_ago = current_time - (7 * 24 * 60 * 60)  # 7 days in seconds
        
        return result.last_modified_timestamp >= seven_days_ago

    def update_daily_metrics(self, pattern: S3Pattern, prefix: str, daily_results: Dict[str, 'S3ListResult']) -> None:
        """Update daily breakdown metrics for any flat patterns.
        
        Args:
            pattern: The S3Pattern being processed
            prefix: The actual prefix (e.g., 'vault/', 'backups/', 'logs/')
            daily_results: Dictionary with date strings as keys and S3ListResult as values
        """
        bucket = pattern.bucket
        pattern_key = pattern.pattern
        
        for date_str, result in daily_results.items():
            if result.file_count > 0:  # Only update metrics for days with files
                self.s3_prefix_daily_file_count.labels(
                    bucket=bucket, 
                    pattern=pattern_key, 
                    prefix=prefix,
                    date=date_str
                ).set(result.file_count)
                
                self.s3_prefix_daily_size_bytes.labels(
                    bucket=bucket, 
                    pattern=pattern_key, 
                    prefix=prefix,
                    date=date_str
                ).set(result.total_size_bytes)

    def get_metrics_summary(self) -> Dict[str, int]:
        """Get a summary of current metrics state.
        
        Returns:
            Dictionary with metrics summary information
        """
        total_tracked_prefixes = sum(len(prefixes) for prefixes in self._tracked_prefixes.values())
        
        return {
            'tracked_patterns': len(self._tracked_prefixes),
            'tracked_prefixes': total_tracked_prefixes,
            'max_prefixes_per_pattern': self.max_prefixes_per_pattern
        }