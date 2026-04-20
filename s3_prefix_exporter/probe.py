"""Probe mode handler for on-demand S3 prefix monitoring."""

import logging
import threading
import time
from typing import Dict, List, Optional
from .models import Config, S3Pattern, DiscoveredPrefix, S3ListResult
from .pattern_discovery import PatternDiscoveryEngine
from .s3_client import S3Client
from .cache import TTLCache
from .metrics import MetricsCollector
from .logging_config import log_error, log_warning

logger = logging.getLogger(__name__)


class ProbeHandler:
    """Handler for probe mode operations that trigger S3 checks on-demand."""
    
    def __init__(self, config: Config, s3_client: S3Client, cache: TTLCache, 
                 metrics_collector: MetricsCollector, pattern_engine: PatternDiscoveryEngine):
        """Initialize probe handler.
        
        Args:
            config: Application configuration
            s3_client: S3 client wrapper
            cache: TTL cache for storing results
            metrics_collector: Metrics collector for updating Prometheus metrics
            pattern_engine: Pattern discovery engine
        """
        self.config = config
        self.s3_client = s3_client
        self.cache = cache
        self.metrics_collector = metrics_collector
        self.pattern_engine = pattern_engine
        
        # Thread safety for concurrent requests
        self._probe_lock = threading.RLock()
        self._active_probes: Dict[str, threading.Event] = {}
        
        logger.info("Probe handler initialized")
    
    def perform_probe(self) -> bool:
        """Perform on-demand probe of all configured patterns.
        
        This method is called when the /metrics endpoint is accessed in probe mode.
        It respects cache TTL to avoid excessive API calls and handles concurrent
        requests safely.
        
        Returns:
            True if probe was successful, False if there were errors
        """
        start_time = time.time()
        overall_success = True
        
        logger.debug("Starting probe operation")
        
        with self._probe_lock:
            try:
                # Process each configured pattern
                for pattern in self.config.patterns:
                    try:
                        pattern_success = self._probe_pattern(pattern)
                        if not pattern_success:
                            overall_success = False
                    except Exception as e:
                        log_error(logger, f"Error probing pattern {pattern.pattern}: {e}",
                                 error_type='pattern_probe_error', component='probe',
                                 operation='probe_pattern', pattern=pattern.pattern,
                                 bucket=pattern.bucket, exc_info=True)
                        self.metrics_collector.record_error('pattern_probe_error', 'probe')
                        self.metrics_collector.record_pattern_error('probe_error', pattern.pattern)
                        overall_success = False
                        # Continue with other patterns despite this error
                
                # Clean up expired cache entries
                try:
                    expired_count = self.cache.cleanup_expired()
                    if expired_count > 0:
                        logger.debug(f"Cleaned up {expired_count} expired cache entries")
                except Exception as e:
                    log_warning(logger, f"Error during cache cleanup: {e}",
                               component='probe', operation='cache_cleanup')
                    self.metrics_collector.record_cache_error('cleanup_error')
                
            except Exception as e:
                log_error(logger, f"Unexpected error in probe operation: {e}",
                         error_type='probe_operation_error', component='probe',
                         operation='perform_probe', exc_info=True)
                self.metrics_collector.record_error('probe_operation_error', 'probe')
                overall_success = False
        
        # Record overall scrape metrics
        duration = time.time() - start_time
        self.metrics_collector.record_scrape_duration(duration)
        self.metrics_collector.record_scrape_success(overall_success)
        
        logger.debug(f"Probe operation completed in {duration:.2f}s, success: {overall_success}")
        return overall_success
    
    def _probe_pattern(self, pattern: S3Pattern) -> bool:
        """Probe a single pattern and update cache and metrics.
        
        Args:
            pattern: S3Pattern to probe
            
        Returns:
            True if pattern probe was successful, False otherwise
        """
        logger.debug(f"Probing pattern: {pattern.pattern}")
        
        try:
            # Check if another thread is already probing this pattern
            pattern_key = pattern.pattern
            if pattern_key in self._active_probes:
                logger.debug(f"Another thread is already probing pattern {pattern_key}, waiting...")
                # Wait for the other probe to complete
                self._active_probes[pattern_key].wait(timeout=30.0)
                logger.debug(f"Finished waiting for pattern {pattern_key} probe")
                return True  # Assume success since another thread handled it
            
            # Mark this pattern as being actively probed
            probe_event = threading.Event()
            self._active_probes[pattern_key] = probe_event
            
            try:
                # Discover prefixes for this pattern
                discovered_prefixes = self.pattern_engine.discover_prefixes(pattern, self.metrics_collector)
                
                if not discovered_prefixes:
                    logger.debug(f"No prefixes discovered for pattern {pattern.pattern}")
                    # Still update metrics to show zero results
                    self.metrics_collector.update_metrics(pattern, [], {})
                    return True
                
                logger.debug(f"Discovered {len(discovered_prefixes)} prefixes for pattern {pattern.pattern}")
                
                # Collect S3 results for each discovered prefix
                results: Dict[str, S3ListResult] = {}
                pattern_success = True
                
                for discovered_prefix in discovered_prefixes:
                    try:
                        result = self._probe_prefix(discovered_prefix, pattern)
                        prefix_key = f"{discovered_prefix.bucket}:{discovered_prefix.prefix}"
                        results[prefix_key] = result
                        
                        # Check if this specific prefix had an error
                        if result.error is not None:
                            pattern_success = False
                        
                    except Exception as e:
                        log_error(logger, f"Error probing prefix {discovered_prefix.prefix}: {e}",
                                 error_type='prefix_probe_error', component='probe',
                                 operation='probe_prefix', pattern=pattern.pattern,
                                 bucket=discovered_prefix.bucket, prefix=discovered_prefix.prefix,
                                 exc_info=True)
                        pattern_success = False
                        # Create error result
                        error_result = S3ListResult(
                            file_count=0,
                            total_size_bytes=0,
                            last_modified_timestamp=0.0,
                            expected_file_present=False,
                            error=str(e)
                        )
                        prefix_key = f"{discovered_prefix.bucket}:{discovered_prefix.prefix}"
                        results[prefix_key] = error_result
                
                # Update metrics with all results
                self.metrics_collector.update_metrics(pattern, discovered_prefixes, results)
                return pattern_success
                
            finally:
                # Signal that this pattern probe is complete and remove from active probes
                probe_event.set()
                self._active_probes.pop(pattern_key, None)
                
        except Exception as e:
            log_error(logger, f"Error in pattern probing for {pattern.pattern}: {e}",
                     error_type='pattern_discovery_error', component='probe',
                     operation='probe_pattern', pattern=pattern.pattern,
                     bucket=pattern.bucket, exc_info=True)
            self.metrics_collector.record_error('pattern_discovery_error', 'probe')
            self.metrics_collector.record_pattern_error('discovery_error', pattern.pattern)
            # Update metrics with empty results to clear stale data
            self.metrics_collector.update_metrics(pattern, [], {})
            return False
    
    def _probe_prefix(self, discovered_prefix: DiscoveredPrefix, pattern: S3Pattern) -> S3ListResult:
        """Probe a single discovered prefix, respecting cache TTL.
        
        Args:
            discovered_prefix: The prefix to probe
            pattern: The original pattern configuration
            
        Returns:
            S3ListResult with the probe results
        """
        bucket = discovered_prefix.bucket
        prefix = discovered_prefix.prefix
        
        # Check if we have valid cached data (respects TTL)
        cached_result = self.cache.get(bucket, prefix)
        if cached_result is not None:
            logger.debug(f"Using cached result for {bucket}:{prefix}")
            return cached_result
        
        # Cache miss or expired - fetch from S3
        logger.debug(f"Fetching fresh data for {bucket}:{prefix}")
        
        start_time = time.time()
        try:
            result = self.s3_client.list_objects(bucket, prefix)
            duration = time.time() - start_time
            
            # Record successful operation
            self.metrics_collector.record_s3_operation_duration(
                bucket, pattern.pattern, duration
            )
            
            # Cache the result
            self.cache.set(bucket, prefix, result, self.config.cache_ttl)
            
            logger.debug(f"Successfully probed {bucket}:{prefix} - "
                        f"{result.file_count} files, {result.total_size_bytes} bytes")
            
            return result
            
        except Exception as e:
            duration = time.time() - start_time
            logger.error(f"Failed to probe {bucket}:{prefix}: {e}")
            
            # Record failed operation
            self.metrics_collector.record_s3_operation_duration(
                bucket, pattern.pattern, duration
            )
            self.metrics_collector.record_error('s3_operation_error', 'probe')
            
            # Extract error details for S3-specific metrics
            if hasattr(e, 'response') and 'Error' in e.response:
                error_code = e.response['Error'].get('Code', 'unknown')
                self.metrics_collector.record_s3_error('operation_error', error_code, bucket)
            
            # Return error result
            error_result = S3ListResult(
                file_count=0,
                total_size_bytes=0,
                last_modified_timestamp=0.0,
                expected_file_present=False,
                error=str(e)
            )
            
            # Cache error result with shorter TTL to retry sooner
            error_ttl = min(60, self.config.cache_ttl // 5)  # 1 minute or 1/5 of normal TTL
            self.cache.set(bucket, prefix, error_result, error_ttl)
            
            return error_result
    
    def get_status(self) -> Dict[str, any]:
        """Get current status of the probe handler.
        
        Returns:
            Dictionary with probe handler status information
        """
        with self._probe_lock:
            return {
                'mode': 'probe',
                'cache_ttl': self.config.cache_ttl,
                'patterns_count': len(self.config.patterns),
                'active_probes': len(self._active_probes),
                'active_probe_patterns': list(self._active_probes.keys())
            }