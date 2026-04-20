"""HTTP server for serving Prometheus metrics and health endpoints."""

import logging
import threading
import time
from typing import Optional, Dict, Any
from flask import Flask, Response
from prometheus_client import generate_latest, CONTENT_TYPE_LATEST
from .models import Config
from .metrics import MetricsCollector
from .cache import TTLCache
from .poller import BackgroundPoller
from .probe import ProbeHandler
from .logging_config import log_error, log_warning

logger = logging.getLogger(__name__)


class HTTPServer:
    """HTTP server for serving Prometheus metrics and health endpoints."""
    
    def __init__(self, config: Config, metrics_collector: MetricsCollector, 
                 cache: TTLCache, poller: Optional[BackgroundPoller] = None,
                 probe_handler: Optional[ProbeHandler] = None):
        """Initialize HTTP server.
        
        Args:
            config: Application configuration
            metrics_collector: Metrics collector for Prometheus metrics
            cache: TTL cache for storing results
            poller: Optional background poller (for polling mode)
            probe_handler: Optional probe handler (for probe mode)
        """
        self.config = config
        self.metrics_collector = metrics_collector
        self.cache = cache
        self.poller = poller
        self.probe_handler = probe_handler
        
        # Create Flask app
        self.app = Flask(__name__)
        self.app.logger.setLevel(logging.WARNING)  # Reduce Flask logging noise
        
        # Setup routes
        self._setup_routes()
        
        # Server state
        self._server_thread: Optional[threading.Thread] = None
        self._running = False
        self._ready = False
        
        logger.info(f"HTTP server initialized on port {config.port}")
    
    def _setup_routes(self) -> None:
        """Setup Flask routes for the HTTP server."""
        
        @self.app.route('/metrics')
        def metrics():
            """Serve Prometheus metrics."""
            try:
                start_time = time.time()
                
                # In probe mode, trigger data collection on-demand
                if self.config.mode == 'probe':
                    logger.debug("Probe mode: triggering on-demand data collection")
                    if self.probe_handler is None:
                        log_error(logger, "Probe mode configured but no probe handler available",
                                 error_type='probe_handler_missing', component='http_server',
                                 operation='metrics_endpoint')
                        self.metrics_collector.record_error('probe_handler_missing', 'http_server')
                        self.metrics_collector.record_http_error('probe_handler_missing', '/metrics')
                        return Response(
                            "Probe mode configured but probe handler not available\n",
                            status=500,
                            mimetype='text/plain'
                        )
                    
                    # Perform probe operation
                    probe_success = self.probe_handler.perform_probe()
                    if not probe_success:
                        log_warning(logger, "Probe operation completed with errors",
                                   component='http_server', operation='metrics_endpoint')
                        # Still serve metrics even if probe had errors
                
                # Generate Prometheus metrics
                metrics_data = generate_latest(self.metrics_collector.registry)
                
                # Record scrape duration (for probe mode, this includes probe time)
                duration = time.time() - start_time
                self.metrics_collector.record_scrape_duration(duration)
                
                logger.debug(f"Served metrics in {duration:.3f}s (mode: {self.config.mode})")
                
                return Response(metrics_data, mimetype=CONTENT_TYPE_LATEST)
                
            except Exception as e:
                log_error(logger, f"Error serving metrics: {e}",
                         error_type='metrics_endpoint_error', component='http_server',
                         operation='metrics_endpoint', exc_info=True)
                self.metrics_collector.record_error('metrics_endpoint_error', 'http_server')
                self.metrics_collector.record_http_error('metrics_generation_error', '/metrics')
                return Response(
                    f"Error generating metrics: {str(e)}\n",
                    status=500,
                    mimetype='text/plain'
                )
        
        @self.app.route('/healthz')
        def healthz():
            """Health check endpoint."""
            try:
                # Basic health check - server is running and components are initialized
                health_status = {
                    'status': 'healthy',
                    'timestamp': time.time(),
                    'mode': self.config.mode
                }
                
                # Add poller status if in polling mode
                if self.config.mode == 'poller' and self.poller:
                    health_status['poller_running'] = self.poller.is_running()
                
                # Check cache health
                cache_stats = self.cache.get_stats()
                health_status['cache_entries'] = cache_stats['active_entries']
                
                logger.debug("Health check passed")
                return Response(
                    f"OK\n",
                    status=200,
                    mimetype='text/plain'
                )
                
            except Exception as e:
                log_error(logger, f"Health check failed: {e}",
                         error_type='health_check_error', component='http_server',
                         operation='health_endpoint', exc_info=True)
                self.metrics_collector.record_error('health_check_error', 'http_server')
                self.metrics_collector.record_http_error('health_check_error', '/healthz')
                return Response(
                    f"Health check failed: {str(e)}\n",
                    status=500,
                    mimetype='text/plain'
                )
        
        @self.app.route('/ready')
        def ready():
            """Readiness check endpoint."""
            try:
                if not self._ready:
                    return Response(
                        "Not ready\n",
                        status=503,
                        mimetype='text/plain'
                    )
                
                # Check if we can serve metrics
                readiness_checks = {
                    'server_ready': self._ready,
                    'metrics_collector_initialized': self.metrics_collector is not None,
                    'cache_initialized': self.cache is not None
                }
                
                # In polling mode, check if poller is running
                if self.config.mode == 'poller':
                    if self.poller is None:
                        readiness_checks['poller_available'] = False
                    else:
                        readiness_checks['poller_running'] = self.poller.is_running()
                
                # In probe mode, check if probe handler is available
                elif self.config.mode == 'probe':
                    readiness_checks['probe_handler_available'] = self.probe_handler is not None
                
                # All checks must pass
                all_ready = all(readiness_checks.values())
                
                if all_ready:
                    logger.debug("Readiness check passed")
                    return Response(
                        "Ready\n",
                        status=200,
                        mimetype='text/plain'
                    )
                else:
                    log_warning(logger, f"Readiness check failed: {readiness_checks}",
                               component='http_server', operation='ready_endpoint')
                    self.metrics_collector.record_http_error('readiness_check_failed', '/ready')
                    return Response(
                        f"Not ready: {readiness_checks}\n",
                        status=503,
                        mimetype='text/plain'
                    )
                
            except Exception as e:
                log_error(logger, f"Readiness check failed: {e}",
                         error_type='readiness_check_error', component='http_server',
                         operation='ready_endpoint', exc_info=True)
                self.metrics_collector.record_error('readiness_check_error', 'http_server')
                self.metrics_collector.record_http_error('readiness_check_error', '/ready')
                return Response(
                    f"Readiness check failed: {str(e)}\n",
                    status=500,
                    mimetype='text/plain'
                )
        
        @self.app.route('/')
        def index():
            """Root endpoint with basic information."""
            info = {
                'service': 'S3 Prefix Exporter',
                'mode': self.config.mode,
                'endpoints': {
                    'metrics': '/metrics',
                    'health': '/healthz',
                    'readiness': '/ready'
                }
            }
            
            response_text = f"""S3 Prefix Exporter

Mode: {info['mode']}

Available endpoints:
- /metrics - Prometheus metrics
- /healthz - Health check
- /ready - Readiness check

"""
            return Response(response_text, mimetype='text/plain')
    
    def start(self) -> None:
        """Start the HTTP server in a background thread."""
        if self._running:
            logger.warning("HTTP server is already running")
            return
        
        logger.info(f"Starting HTTP server on port {self.config.port}")
        
        self._running = True
        self._server_thread = threading.Thread(
            target=self._run_server,
            daemon=True
        )
        self._server_thread.start()
        
        # Wait a moment for server to start
        time.sleep(0.1)
        
        logger.info("HTTP server started successfully")
    
    def stop(self, timeout: float = 5.0) -> None:
        """Stop the HTTP server.
        
        Args:
            timeout: Maximum time to wait for server to stop
        """
        if not self._running:
            logger.info("HTTP server is not running")
            return
        
        logger.info("Stopping HTTP server")
        self._running = False
        self._ready = False
        
        # Note: Flask's development server doesn't have a clean shutdown method
        # In production, this would be handled by a proper WSGI server
        
        if self._server_thread and self._server_thread.is_alive():
            self._server_thread.join(timeout=timeout)
            
            if self._server_thread.is_alive():
                logger.warning(f"HTTP server thread did not stop within {timeout}s")
            else:
                logger.info("HTTP server stopped successfully")
        
        self._server_thread = None
    
    def set_ready(self, ready: bool = True) -> None:
        """Set the readiness status of the server.
        
        Args:
            ready: Whether the server should report as ready
        """
        self._ready = ready
        logger.debug(f"Server readiness set to: {ready}")
    
    def is_running(self) -> bool:
        """Check if the HTTP server is currently running."""
        return self._running and self._server_thread is not None and self._server_thread.is_alive()
    
    def _run_server(self) -> None:
        """Run the Flask server (internal method)."""
        try:
            # Disable Flask's request logging in production
            import logging as flask_logging
            flask_logging.getLogger('werkzeug').setLevel(logging.WARNING)
            
            # Run Flask server
            self.app.run(
                host='0.0.0.0',
                port=self.config.port,
                debug=False,
                use_reloader=False,
                threaded=True
            )
        except Exception as e:
            log_error(logger, f"HTTP server error: {e}",
                     error_type='http_server_error', component='http_server',
                     operation='run_server', exc_info=True)
            self._running = False
    
    def get_status(self) -> Dict[str, Any]:
        """Get current status of the HTTP server.
        
        Returns:
            Dictionary with server status information
        """
        return {
            'running': self.is_running(),
            'ready': self._ready,
            'port': self.config.port,
            'mode': self.config.mode,
            'thread_alive': self._server_thread.is_alive() if self._server_thread else False
        }