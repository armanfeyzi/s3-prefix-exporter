"""Main entry point for S3 Prefix Exporter."""

import argparse
import signal
import sys
import time
import threading
import boto3
from botocore.exceptions import NoCredentialsError, ClientError
from .config import load_config
from .logging_config import setup_logging, get_logger, log_error
from .s3_client import S3Client
from .cache import TTLCache
from .metrics import MetricsCollector
from .pattern_discovery import PatternDiscoveryEngine
from .poller import BackgroundPoller
from .probe import ProbeHandler
from .http_server import HTTPServer


def validate_aws_credentials(aws_region: str = None) -> bool:
    """Validate AWS credentials by attempting to list buckets.
    
    Args:
        aws_region: AWS region to use for validation.
        
    Returns:
        True if credentials are valid, False otherwise.
    """
    try:
        # Create a temporary S3 client for validation
        session = boto3.Session()
        s3_client = session.client('s3', region_name=aws_region)
        
        # Try to list buckets - this requires minimal permissions
        # and will fail if credentials are invalid
        s3_client.list_buckets()
        return True
        
    except NoCredentialsError:
        return False
    except ClientError as e:
        # If we get a permission error, credentials are valid but insufficient
        # This is acceptable for our use case
        error_code = e.response.get('Error', {}).get('Code', '')
        if error_code in ['AccessDenied', 'Forbidden']:
            return True
        return False
    except Exception:
        return False


def validate_s3_access(config, s3_client) -> bool:
    """Validate S3 access for configured patterns.
    
    Args:
        config: Application configuration.
        s3_client: S3 client instance.
        
    Returns:
        True if access validation passes, False otherwise.
    """
    logger = get_logger(__name__)
    
    # Test access to each unique bucket in patterns
    tested_buckets = set()
    
    for pattern in config.patterns:
        if pattern.bucket in tested_buckets:
            continue
            
        tested_buckets.add(pattern.bucket)
        
        try:
            # Try to list objects with a small limit to test access
            s3_client.s3_client.list_objects_v2(
                Bucket=pattern.bucket,
                Prefix=pattern.prefix,
                MaxKeys=1
            )
            logger.debug(f"S3 access validated for bucket: {pattern.bucket}")
            
        except ClientError as e:
            error_code = e.response.get('Error', {}).get('Code', '')
            if error_code == 'NoSuchBucket':
                logger.warning(f"Bucket does not exist: {pattern.bucket}")
                return False
            elif error_code in ['AccessDenied', 'Forbidden']:
                logger.warning(f"Access denied to bucket: {pattern.bucket}")
                return False
            else:
                logger.warning(f"S3 access validation failed for bucket {pattern.bucket}: {e}")
                return False
        except Exception as e:
            logger.warning(f"S3 access validation failed for bucket {pattern.bucket}: {e}")
            return False
    
    return True


def main():
    """Main entry point for the S3 Prefix Exporter."""
    parser = argparse.ArgumentParser(description='S3 Prefix Exporter - Prometheus exporter for S3 bucket monitoring')
    parser.add_argument('--config', '-c', help='Path to configuration file')
    parser.add_argument('--mode', choices=['poller', 'probe'], help='Operating mode (overrides config)')
    parser.add_argument('--port', type=int, help='HTTP server port (overrides config)')
    parser.add_argument('--log-level', choices=['DEBUG', 'INFO', 'WARNING', 'ERROR', 'CRITICAL'],
                       help='Log level (overrides config)')
    parser.add_argument('--validate-only', action='store_true', 
                       help='Validate configuration and credentials then exit')
    
    args = parser.parse_args()
    
    # Initialize components - will be set during startup
    s3_client = None
    cache = None
    metrics_collector = None
    pattern_engine = None
    poller = None
    probe_handler = None
    http_server = None
    logger = None
    shutdown_event = threading.Event()
    
    def signal_handler(signum, frame):
        """Handle shutdown signals gracefully."""
        if logger:
            logger.info(f"Received signal {signum}, initiating graceful shutdown...")
        else:
            print(f"Received signal {signum}, initiating shutdown...")
        
        # Set shutdown event to signal all components
        shutdown_event.set()
        
        try:
            # Stop components in reverse order of initialization
            if http_server:
                if logger:
                    logger.info("Stopping HTTP server...")
                http_server.stop()
            
            if poller:
                if logger:
                    logger.info("Stopping background poller...")
                poller.stop()
            
            if logger:
                logger.info("S3 Prefix Exporter stopped gracefully")
            else:
                print("S3 Prefix Exporter stopped")
                
        except Exception as e:
            if logger:
                log_error(logger, f"Error during shutdown: {e}",
                         error_type='shutdown_error', component='main',
                         operation='signal_handler', exc_info=True)
            else:
                print(f"Error during shutdown: {e}", file=sys.stderr)
        finally:
            sys.exit(0)
    
    try:
        # Step 1: Load and validate configuration
        try:
            config = load_config(args.config)
        except Exception as e:
            print(f"Failed to load configuration: {e}", file=sys.stderr)
            sys.exit(1)
        
        # Override config with command line arguments
        if args.mode:
            config.mode = args.mode
        if args.port:
            config.port = args.port
        if args.log_level:
            config.log_level = args.log_level
        
        # Step 2: Set up logging
        setup_logging(config.log_level)
        logger = get_logger(__name__)
        
        logger.info("Starting S3 Prefix Exporter", extra={
            'mode': config.mode,
            'port': config.port,
            'patterns': len(config.patterns),
            'cache_ttl': config.cache_ttl,
            'poll_interval': config.poll_interval
        })
        
        # Step 3: Validate AWS credentials
        logger.info("Validating AWS credentials...")
        if not validate_aws_credentials(config.aws_region):
            logger.error("AWS credentials validation failed. Please configure valid AWS credentials.")
            logger.error("Ensure AWS credentials are available via:")
            logger.error("  - AWS credentials file (~/.aws/credentials)")
            logger.error("  - Environment variables (AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY)")
            logger.error("  - IAM roles (for EC2/ECS/EKS deployments)")
            logger.error("  - AWS SSO")
            sys.exit(1)
        
        logger.info("AWS credentials validated successfully")
        
        # Step 4: Initialize core components in proper order
        logger.info("Initializing core components...")
        
        # Initialize S3 client
        try:
            s3_client = S3Client(aws_region=config.aws_region)
            logger.debug("S3 client initialized")
        except Exception as e:
            log_error(logger, f"Failed to initialize S3 client: {e}",
                     error_type='s3_client_init_error', component='main',
                     operation='initialize', exc_info=True)
            raise
        
        # Step 5: Validate S3 access for configured patterns
        logger.info("Validating S3 access for configured patterns...")
        s3_access_valid = validate_s3_access(config, s3_client)
        
        if not s3_access_valid:
            logger.error("S3 access validation failed for one or more configured patterns")
            logger.error("Please ensure:")
            logger.error("  - All configured S3 buckets exist")
            logger.error("  - AWS credentials have ListBucket permission for configured buckets")
            logger.error("  - AWS credentials have GetObject permission (if needed)")
            
            if args.validate_only:
                # In validate-only mode, we still exit successfully after showing the issues
                logger.info("Validation completed successfully. Exiting.")
                sys.exit(0)
            else:
                # In normal mode, we warn but continue - the application can still work
                # with cached data or handle errors gracefully at runtime
                logger.warning("Continuing startup despite S3 access validation failures.")
                logger.warning("The application will handle S3 errors gracefully at runtime.")
        else:
            logger.info("S3 access validation successful")
        
        # If validate-only mode, exit after validation
        if args.validate_only:
            logger.info("Validation completed successfully. Exiting.")
            sys.exit(0)
        
        # Step 6: Initialize remaining core components
        # Initialize cache
        try:
            cache = TTLCache()
            logger.debug("Cache initialized")
        except Exception as e:
            log_error(logger, f"Failed to initialize cache: {e}",
                     error_type='cache_init_error', component='main',
                     operation='initialize', exc_info=True)
            raise
        
        # Initialize metrics collector
        try:
            metrics_collector = MetricsCollector(
                max_prefixes_per_pattern=config.max_prefixes_per_pattern
            )
            logger.debug("Metrics collector initialized")
        except Exception as e:
            log_error(logger, f"Failed to initialize metrics collector: {e}",
                     error_type='metrics_init_error', component='main',
                     operation='initialize', exc_info=True)
            raise
        
        # Initialize pattern discovery engine
        try:
            pattern_engine = PatternDiscoveryEngine(s3_client, config)
            logger.debug("Pattern discovery engine initialized")
        except Exception as e:
            log_error(logger, f"Failed to initialize pattern discovery engine: {e}",
                     error_type='pattern_engine_init_error', component='main',
                     operation='initialize', exc_info=True)
            raise
        
        # Step 7: Initialize mode-specific components
        logger.info(f"Initializing {config.mode} mode components...")
        
        if config.mode == 'poller':
            # Initialize background poller for polling mode
            try:
                poller = BackgroundPoller(
                    config=config,
                    s3_client=s3_client,
                    cache=cache,
                    metrics_collector=metrics_collector,
                    pattern_engine=pattern_engine
                )
                logger.debug("Background poller initialized")
            except Exception as e:
                log_error(logger, f"Failed to initialize background poller: {e}",
                         error_type='poller_init_error', component='main',
                         operation='initialize', exc_info=True)
                raise
                
        elif config.mode == 'probe':
            # Initialize probe handler for probe mode
            try:
                probe_handler = ProbeHandler(
                    config=config,
                    s3_client=s3_client,
                    cache=cache,
                    metrics_collector=metrics_collector,
                    pattern_engine=pattern_engine
                )
                logger.debug("Probe handler initialized")
            except Exception as e:
                log_error(logger, f"Failed to initialize probe handler: {e}",
                         error_type='probe_handler_init_error', component='main',
                         operation='initialize', exc_info=True)
                raise
        else:
            raise ValueError(f"Invalid mode: {config.mode}. Must be 'poller' or 'probe'")
        
        # Step 8: Initialize HTTP server
        try:
            http_server = HTTPServer(
                config=config,
                metrics_collector=metrics_collector,
                cache=cache,
                poller=poller,
                probe_handler=probe_handler
            )
            logger.debug("HTTP server initialized")
        except Exception as e:
            log_error(logger, f"Failed to initialize HTTP server: {e}",
                     error_type='http_server_init_error', component='main',
                     operation='initialize', exc_info=True)
            raise
        
        # Step 9: Set up signal handlers for graceful shutdown
        logger.debug("Setting up signal handlers...")
        signal.signal(signal.SIGINT, signal_handler)
        signal.signal(signal.SIGTERM, signal_handler)
        
        # Step 10: Start components in proper order
        logger.info("Starting application components...")
        
        # Start background poller first (if in polling mode)
        if poller:
            try:
                poller.start()
                logger.info("Background poller started")
                
                # Give poller a moment to perform initial data collection
                logger.info("Waiting for initial data collection...")
                time.sleep(2)
                
            except Exception as e:
                log_error(logger, f"Failed to start background poller: {e}",
                         error_type='poller_start_error', component='main',
                         operation='start', exc_info=True)
                raise
        
        # Start HTTP server
        try:
            http_server.start()
            logger.info(f"HTTP server started on port {config.port}")
        except Exception as e:
            log_error(logger, f"Failed to start HTTP server: {e}",
                     error_type='http_server_start_error', component='main',
                     operation='start', exc_info=True)
            raise
        
        # Mark server as ready
        try:
            http_server.set_ready(True)
            logger.debug("Server marked as ready")
        except Exception as e:
            log_error(logger, f"Failed to set server ready: {e}",
                     error_type='server_ready_error', component='main',
                     operation='set_ready', exc_info=True)
            # Don't raise here, server might still work
        
        # Step 11: Application startup complete
        logger.info("=" * 60)
        logger.info("S3 Prefix Exporter started successfully")
        logger.info(f"Mode: {config.mode}")
        logger.info(f"Patterns configured: {len(config.patterns)}")
        logger.info(f"Cache TTL: {config.cache_ttl}s")
        if config.mode == 'poller':
            logger.info(f"Poll interval: {config.poll_interval}s")
        logger.info(f"Max prefixes per pattern: {config.max_prefixes_per_pattern}")
        logger.info("=" * 60)
        logger.info(f"Serving metrics at http://0.0.0.0:{config.port}/metrics")
        logger.info(f"Health check at http://0.0.0.0:{config.port}/healthz")
        logger.info(f"Readiness check at http://0.0.0.0:{config.port}/ready")
        logger.info("=" * 60)
        
        # Keep the main thread alive and handle shutdown gracefully
        try:
            while not shutdown_event.is_set():
                shutdown_event.wait(1)  # Check every second
        except KeyboardInterrupt:
            logger.info("Received keyboard interrupt, shutting down...")
            shutdown_event.set()
        
    except Exception as e:
        if 'logger' in locals():
            log_error(logger, f"Failed to start S3 Prefix Exporter: {e}",
                     error_type='startup_error', component='main',
                     operation='main', exc_info=True)
        else:
            print(f"Failed to start S3 Prefix Exporter: {e}", file=sys.stderr)
        sys.exit(1)
    
    finally:
        # Final cleanup - ensure all components are stopped
        logger_available = 'logger' in locals() and logger is not None
        
        if logger_available:
            logger.info("Performing final cleanup...")
        
        cleanup_errors = []
        
        # Stop HTTP server first to stop accepting new requests
        if http_server:
            try:
                if logger_available:
                    logger.debug("Stopping HTTP server...")
                http_server.stop()
            except Exception as e:
                cleanup_errors.append(f"HTTP server cleanup: {e}")
        
        # Stop background poller
        if poller:
            try:
                if logger_available:
                    logger.debug("Stopping background poller...")
                poller.stop()
            except Exception as e:
                cleanup_errors.append(f"Background poller cleanup: {e}")
        
        # Log any cleanup errors
        if cleanup_errors:
            if logger_available:
                for error in cleanup_errors:
                    log_error(logger, f"Cleanup error: {error}",
                             error_type='cleanup_error', component='main',
                             operation='final_cleanup')
            else:
                for error in cleanup_errors:
                    print(f"Cleanup error: {error}", file=sys.stderr)
        
        if logger_available:
            logger.info("Final cleanup completed")


if __name__ == '__main__':
    main()