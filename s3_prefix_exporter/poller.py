"""Background poller for continuous monitoring of S3 prefixes."""

import logging
import threading
import time
from typing import Dict, Optional
from .models import Config, S3Pattern, DiscoveredPrefix, S3ListResult
from .pattern_discovery import PatternDiscoveryEngine
from .s3_client import S3Client
from .cache import TTLCache
from .metrics import MetricsCollector
from .logging_config import log_error, log_warning

logger = logging.getLogger(__name__)


class BackgroundPoller:
    """Background poller for continuous monitoring and cache refresh."""
    
    def __init__(self, config: Config, s3_client: S3Client, cache: TTLCache, 
                 metrics_collector: MetricsCollector, pattern_engine: PatternDiscoveryEngine):
        """Initialize background poller.
        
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
        
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._running = False
        
        logger.info(f"Background poller initialized with {config.poll_interval}s interval")
    
    def start(self) -> None:
        """Start the background polling thread."""
        if self._running:
            logger.warning("Background poller is already running")
            return
        
        logger.info("Starting background poller")
        self._stop_event.clear()
        self._running = True
        
        self._thread = threading.Thread(target=self._polling_loop, daemon=True)
        self._thread.start()
        
        logger.info("Background poller started successfully")
    
    def stop(self, timeout: float = 30.0) -> None:
        """Stop the background polling thread.
        
        Args:
            timeout: Maximum time to wait for thread to stop
        """
        if not self._running:
            logger.info("Background poller is not running")
            return
        
        logger.info("Stopping background poller")
        self._stop_event.set()
        
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=timeout)
            
            if self._thread.is_alive():
                logger.warning(f"Background poller thread did not stop within {timeout}s")
            else:
                logger.info("Background poller stopped successfully")
        
        self._running = False
        self._thread = None
    
    def is_running(self) -> bool:
        """Check if the background poller is currently running."""
        return self._running and self._thread is not None and self._thread.is_alive()
    
    def _polling_loop(self) -> None:
        """Main polling loop that runs in the background thread."""
        logger.info("Background polling loop started")
        
        # Perform initial poll immediately
        self._perform_poll_cycle()
        
        while not self._stop_event.is_set():
            try:
                # Wait for poll interval or stop event
                if self._stop_event.wait(timeout=self.config.poll_interval):
                    # Stop event was set
                    break
                
                # Perform polling cycle
                self._perform_poll_cycle()
                
            except Exception as e:
                log_error(logger, f"Unexpected error in polling loop: {e}",
                         error_type='polling_loop_error', component='poller',
                         operation='polling_loop', exc_info=True)
                self.metrics_collector.record_error('polling_loop_error', 'poller')
                
                # Continue polling despite errors - don't let one error stop the poller
                # Wait a bit before retrying to avoid tight error loops
                if not self._stop_event.wait(timeout=min(60, self.config.poll_interval)):
                    continue
                else:
                    break
        
        logger.info("Background polling loop stopped")
    
    def _perform_poll_cycle(self) -> None:
        """Perform a single polling cycle for all configured patterns."""
        start_time = time.time()
        overall_success = True
        
        logger.debug("Starting poll cycle")
        
        try:
            # Process each configured pattern
            for pattern in self.config.patterns:
                if self._stop_event.is_set():
                    logger.debug("Stop event set during poll cycle, breaking")
                    break
                
                try:
                    self._poll_pattern(pattern)
                except Exception as e:
                    log_error(logger, f"Error polling pattern {pattern.pattern}: {e}",
                             error_type='pattern_poll_error', component='poller',
                             operation='poll_pattern', pattern=pattern.pattern,
                             bucket=pattern.bucket, exc_info=True)
                    self.metrics_collector.record_error('pattern_poll_error', 'poller')
                    self.metrics_collector.record_pattern_error('poll_error', pattern.pattern)
                    overall_success = False
                    # Continue with other patterns despite this error
            
            # Clean up expired cache entries
            try:
                expired_count = self.cache.cleanup_expired()
                if expired_count > 0:
                    logger.debug(f"Cleaned up {expired_count} expired cache entries")
            except Exception as e:
                log_warning(logger, f"Error during cache cleanup: {e}",
                           component='poller', operation='cache_cleanup')
                self.metrics_collector.record_cache_error('cleanup_error')
            
        except Exception as e:
            log_error(logger, f"Unexpected error in poll cycle: {e}",
                     error_type='poll_cycle_error', component='poller',
                     operation='poll_cycle', exc_info=True)
            self.metrics_collector.record_error('poll_cycle_error', 'poller')
            overall_success = False
        
        # Record overall scrape metrics
        duration = time.time() - start_time
        self.metrics_collector.record_scrape_duration(duration)
        self.metrics_collector.record_scrape_success(overall_success)
        
        logger.debug(f"Poll cycle completed in {duration:.2f}s, success: {overall_success}")
    
    def _poll_pattern(self, pattern: S3Pattern) -> None:
        """Poll a single pattern and update cache and metrics.
        
        Args:
            pattern: S3Pattern to poll
        """
        logger.debug(f"Polling pattern: {pattern.pattern}")
        
        try:
            # Discover prefixes for this pattern
            discovered_prefixes = self.pattern_engine.discover_prefixes(pattern, self.metrics_collector)
            
            if not discovered_prefixes:
                logger.debug(f"No prefixes discovered for pattern {pattern.pattern}")
                # Still update metrics to show zero results
                self.metrics_collector.update_metrics(pattern, [], {})
                return
            
            logger.debug(f"Discovered {len(discovered_prefixes)} prefixes for pattern {pattern.pattern}")
            
            # Collect S3 results for each discovered prefix
            results: Dict[str, S3ListResult] = {}
            
            for discovered_prefix in discovered_prefixes:
                if self._stop_event.is_set():
                    logger.debug("Stop event set during prefix polling, breaking")
                    break
                
                try:
                    # Check if this is a missing data point
                    if discovered_prefix.is_missing_data:
                        # Create zero result for missing data
                        result = S3ListResult(
                            file_count=0,
                            total_size_bytes=0,
                            last_modified_timestamp=0.0,
                            expected_file_present=False,
                            error=None
                        )
                        logger.debug(f"Generated zero result for missing data: {discovered_prefix.prefix}")
                    else:
                        # Normal polling for actual prefixes
                        result = self._poll_prefix(discovered_prefix, pattern)
                    
                    prefix_key = f"{discovered_prefix.bucket}:{discovered_prefix.prefix}"
                    results[prefix_key] = result
                    
                except Exception as e:
                    log_error(logger, f"Error polling prefix {discovered_prefix.prefix}: {e}",
                             error_type='prefix_poll_error', component='poller',
                             operation='poll_prefix', pattern=pattern.pattern,
                             bucket=discovered_prefix.bucket, prefix=discovered_prefix.prefix,
                             exc_info=True)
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
            
        except Exception as e:
            log_error(logger, f"Error in pattern polling for {pattern.pattern}: {e}",
                     error_type='pattern_discovery_error', component='poller',
                     operation='poll_pattern', pattern=pattern.pattern,
                     bucket=pattern.bucket, exc_info=True)
            self.metrics_collector.record_error('pattern_discovery_error', 'poller')
            self.metrics_collector.record_pattern_error('discovery_error', pattern.pattern)
            # Update metrics with empty results to clear stale data
            self.metrics_collector.update_metrics(pattern, [], {})
    
    def _poll_prefix(self, discovered_prefix: DiscoveredPrefix, pattern: S3Pattern) -> S3ListResult:
        """Poll a single discovered prefix and update cache.
        
        Args:
            discovered_prefix: The prefix to poll
            pattern: The original pattern configuration
            
        Returns:
            S3ListResult with the polling results
        """
        bucket = discovered_prefix.bucket
        prefix = discovered_prefix.prefix
        
        # Check if we have valid cached data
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
            
            logger.debug(f"Successfully polled {bucket}:{prefix} - "
                        f"{result.file_count} files, {result.total_size_bytes} bytes")
            
            return result
            
        except Exception as e:
            duration = time.time() - start_time
            logger.error(f"Failed to poll {bucket}:{prefix}: {e}")
            
            # Record failed operation
            self.metrics_collector.record_s3_operation_duration(
                bucket, pattern.pattern, duration
            )
            self.metrics_collector.record_error('s3_operation_error', 'poller')
            
            # Extract error details for S3-specific metrics
            if hasattr(e, 'response') and hasattr(e.response, '__getitem__') and 'Error' in e.response:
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
    
    def force_refresh(self) -> None:
        """Force an immediate refresh of all patterns (non-blocking).
        
        This method triggers a poll cycle immediately without waiting for the
        next scheduled interval. Useful for testing or manual refresh.
        """
        if not self._running:
            logger.warning("Cannot force refresh - background poller is not running")
            return
        
        logger.info("Forcing immediate poll cycle")
        
        # Run poll cycle in a separate thread to avoid blocking
        refresh_thread = threading.Thread(
            target=self._perform_poll_cycle,
            daemon=True
        )
        refresh_thread.start()
    
    def get_status(self) -> Dict[str, any]:
        """Get current status of the background poller.
        
        Returns:
            Dictionary with poller status information
        """
        return {
            'running': self.is_running(),
            'poll_interval': self.config.poll_interval,
            'cache_ttl': self.config.cache_ttl,
            'patterns_count': len(self.config.patterns),
            'thread_alive': self._thread.is_alive() if self._thread else False
        }