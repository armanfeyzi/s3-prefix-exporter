"""S3 client wrapper with error handling and metrics collection."""

import boto3
import time
import logging
from typing import List, Optional, Dict, Any
from botocore.exceptions import ClientError, BotoCoreError, NoCredentialsError, EndpointConnectionError
from botocore.config import Config as BotoConfig
from .models import S3ListResult
from .logging_config import log_error, log_warning
import random

logger = logging.getLogger(__name__)


class S3Client:
    """S3 client wrapper with error handling, retries, and metrics collection."""
    
    def __init__(self, aws_region: Optional[str] = None, timeout: int = 30):
        """Initialize S3 client with configuration.
        
        Args:
            aws_region: AWS region to use. If None, uses default from environment.
            timeout: Timeout for S3 operations in seconds.
        """
        self.timeout = timeout
        self.max_retries = 3
        self.base_delay = 1.0  # Base delay for exponential backoff
        
        # Configure boto3 client with timeouts and retries
        boto_config = BotoConfig(
            region_name=aws_region,
            connect_timeout=timeout,
            read_timeout=timeout,
            retries={
                'max_attempts': 1,  # We handle retries manually for better control
                'mode': 'standard'
            }
        )
        
        try:
            self.s3_client = boto3.client('s3', config=boto_config)
            logger.info(f"S3 client initialized with region: {aws_region or 'default'}")
        except NoCredentialsError as e:
            log_error(logger, "AWS credentials not found. Please configure AWS credentials.",
                     error_type='credentials_error', error_code='NoCredentialsError',
                     component='s3_client', operation='initialize', exc_info=True)
            raise
        except Exception as e:
            log_error(logger, f"Failed to initialize S3 client: {e}",
                     error_type='initialization_error', component='s3_client',
                     operation='initialize', exc_info=True)
            raise
    
    def list_objects(self, bucket: str, prefix: str) -> S3ListResult:
        """List objects in S3 prefix and return aggregated metrics.
        
        Args:
            bucket: S3 bucket name
            prefix: S3 prefix to list
            
        Returns:
            S3ListResult with file count, total size, and latest timestamp
        """
        try:
            result = self._list_objects_with_retry(bucket, prefix)
            logger.debug(f"Successfully listed {result.file_count} objects in s3://{bucket}/{prefix}")
            return result
            
        except Exception as e:
            error_type = self._get_error_type(e)
            error_code = self._get_error_code(e)
            aws_request_id = self._get_aws_request_id(e)
            http_status = self._get_http_status(e)
            
            log_error(logger, f"Failed to list objects in s3://{bucket}/{prefix}: {e}",
                     error_type=error_type, error_code=error_code, component='s3_client',
                     operation='list_objects', bucket=bucket, prefix=prefix,
                     aws_request_id=aws_request_id, http_status=http_status, exc_info=True)
            
            # Return error result
            return S3ListResult(
                file_count=0,
                total_size_bytes=0,
                last_modified_timestamp=0.0,
                expected_file_present=False,
                error=str(e)
            )
    

    
    def list_common_prefixes(self, bucket: str, prefix: str, delimiter: str = '/') -> List[str]:
        """List common prefixes (directories) in S3 bucket.
        
        Args:
            bucket: S3 bucket name
            prefix: S3 prefix to search under
            delimiter: Delimiter for directory separation (default: '/')
            
        Returns:
            List of common prefixes (directory paths)
        """
        try:
            prefixes = self._list_common_prefixes_with_retry(bucket, prefix, delimiter)
            logger.debug(f"Found {len(prefixes)} common prefixes in s3://{bucket}/{prefix}")
            return prefixes
            
        except Exception as e:
            error_type = self._get_error_type(e)
            error_code = self._get_error_code(e)
            aws_request_id = self._get_aws_request_id(e)
            http_status = self._get_http_status(e)
            
            log_error(logger, f"Failed to list common prefixes in s3://{bucket}/{prefix}: {e}",
                     error_type=error_type, error_code=error_code, component='s3_client',
                     operation='list_common_prefixes', bucket=bucket, prefix=prefix,
                     aws_request_id=aws_request_id, http_status=http_status, exc_info=True)
            return []
    
    def _list_objects_with_retry(self, bucket: str, prefix: str) -> S3ListResult:
        """List objects with retry logic and exponential backoff."""
        last_exception = None
        
        for attempt in range(self.max_retries + 1):
            try:
                return self._list_objects_single_attempt(bucket, prefix)
                
            except Exception as e:
                last_exception = e
                
                if attempt < self.max_retries:
                    if self._should_retry(e):
                        delay = self._calculate_backoff_delay(attempt, e)
                        error_type = self._get_error_type(e)
                        error_code = self._get_error_code(e)
                        
                        log_warning(logger, f"S3 list_objects attempt {attempt + 1} failed, retrying in {delay:.2f}s: {e}",
                                   component='s3_client', operation='list_objects', bucket=bucket, prefix=prefix)
                        
                        time.sleep(delay)
                        continue
                    else:
                        error_type = self._get_error_type(e)
                        error_code = self._get_error_code(e)
                        
                        log_error(logger, f"S3 list_objects failed with non-retryable error: {e}",
                                 error_type=error_type, error_code=error_code, component='s3_client',
                                 operation='list_objects', bucket=bucket, prefix=prefix, exc_info=True)
                        break
                else:
                    error_type = self._get_error_type(e)
                    error_code = self._get_error_code(e)
                    
                    log_error(logger, f"S3 list_objects failed after {self.max_retries} retries: {e}",
                             error_type=error_type, error_code=error_code, component='s3_client',
                             operation='list_objects', bucket=bucket, prefix=prefix,
                             retry_attempt=self.max_retries, exc_info=True)
        
        # All retries exhausted or non-retryable error
        raise last_exception
    
    def _list_common_prefixes_with_retry(self, bucket: str, prefix: str, delimiter: str) -> List[str]:
        """List common prefixes with retry logic and exponential backoff."""
        last_exception = None
        
        for attempt in range(self.max_retries + 1):
            try:
                return self._list_common_prefixes_single_attempt(bucket, prefix, delimiter)
                
            except Exception as e:
                last_exception = e
                
                if attempt < self.max_retries:
                    if self._should_retry(e):
                        delay = self._calculate_backoff_delay(attempt, e)
                        error_type = self._get_error_type(e)
                        error_code = self._get_error_code(e)
                        
                        log_warning(logger, f"S3 list_common_prefixes attempt {attempt + 1} failed, retrying in {delay:.2f}s: {e}",
                                   component='s3_client', operation='list_common_prefixes', bucket=bucket, prefix=prefix)
                        
                        time.sleep(delay)
                        continue
                    else:
                        error_type = self._get_error_type(e)
                        error_code = self._get_error_code(e)
                        
                        log_error(logger, f"S3 list_common_prefixes failed with non-retryable error: {e}",
                                 error_type=error_type, error_code=error_code, component='s3_client',
                                 operation='list_common_prefixes', bucket=bucket, prefix=prefix, exc_info=True)
                        break
                else:
                    error_type = self._get_error_type(e)
                    error_code = self._get_error_code(e)
                    
                    log_error(logger, f"S3 list_common_prefixes failed after {self.max_retries} retries: {e}",
                             error_type=error_type, error_code=error_code, component='s3_client',
                             operation='list_common_prefixes', bucket=bucket, prefix=prefix,
                             retry_attempt=self.max_retries, exc_info=True)
        
        # All retries exhausted or non-retryable error
        raise last_exception
    
    def _list_objects_single_attempt(self, bucket: str, prefix: str) -> S3ListResult:
        """Single attempt to list objects in S3 prefix."""
        file_count = 0
        total_size_bytes = 0
        last_modified_timestamp = 0.0
        expected_file_present = False
        
        # Use paginator to handle large result sets
        paginator = self.s3_client.get_paginator('list_objects_v2')
        page_iterator = paginator.paginate(
            Bucket=bucket,
            Prefix=prefix,
            PaginationConfig={'PageSize': 1000}
        )
        
        for page in page_iterator:
            contents = page.get('Contents', [])
            
            for obj in contents:
                file_count += 1
                size = obj.get('Size', 0)
                total_size_bytes += size
                
                # Track latest modification time
                last_modified = obj.get('LastModified')
                if last_modified:
                    timestamp = last_modified.timestamp()
                    if timestamp > last_modified_timestamp:
                        last_modified_timestamp = timestamp
                
                # Mark as having files present
                expected_file_present = True
        
        return S3ListResult(
            file_count=file_count,
            total_size_bytes=total_size_bytes,
            last_modified_timestamp=last_modified_timestamp,
            expected_file_present=expected_file_present
        )
    
    def _list_common_prefixes_single_attempt(self, bucket: str, prefix: str, delimiter: str) -> List[str]:
        """Single attempt to list common prefixes in S3 bucket."""
        common_prefixes = []
        
        # Use paginator to handle large result sets
        paginator = self.s3_client.get_paginator('list_objects_v2')
        page_iterator = paginator.paginate(
            Bucket=bucket,
            Prefix=prefix,
            Delimiter=delimiter,
            PaginationConfig={'PageSize': 1000}
        )
        
        for page in page_iterator:
            prefixes = page.get('CommonPrefixes', [])
            for prefix_info in prefixes:
                prefix_name = prefix_info.get('Prefix', '')
                if prefix_name:
                    common_prefixes.append(prefix_name)
        
        return common_prefixes
    
    def _should_retry(self, exception: Exception) -> bool:
        """Determine if an exception should trigger a retry.
        
        Args:
            exception: The exception that occurred
            
        Returns:
            True if the operation should be retried, False otherwise
        """
        # Retry on network/timeout errors
        if isinstance(exception, (BotoCoreError,)):
            return True
        
        # Retry on specific AWS errors
        if isinstance(exception, ClientError):
            error_code = exception.response.get('Error', {}).get('Code', '')
            
            # Retry on throttling and server errors
            retryable_codes = {
                'Throttling',
                'ThrottlingException', 
                'RequestTimeout',
                'RequestTimeoutException',
                'InternalError',
                'ServiceUnavailable',
                'SlowDown'
            }
            
            if error_code in retryable_codes:
                return True
            
            # Retry on 5xx HTTP status codes
            http_status = exception.response.get('ResponseMetadata', {}).get('HTTPStatusCode', 0)
            if 500 <= http_status < 600:
                return True
        
        return False
    
    def _calculate_backoff_delay(self, attempt: int, exception: Exception) -> float:
        """Calculate delay for exponential backoff with jitter.
        
        Args:
            attempt: Current attempt number (0-based)
            exception: The exception that triggered the retry
            
        Returns:
            Delay in seconds
        """
        # Base exponential backoff: 1s, 2s, 4s, 8s, ...
        delay = self.base_delay * (2 ** attempt)
        
        # Check for Retry-After header in AWS responses
        if isinstance(exception, ClientError):
            retry_after = exception.response.get('ResponseMetadata', {}).get('HTTPHeaders', {}).get('retry-after')
            if retry_after:
                try:
                    return float(retry_after)
                except (ValueError, TypeError):
                    pass
        
        # Add jitter to avoid thundering herd (±25% of delay)
        jitter = delay * 0.25 * (2 * random.random() - 1)
        delay += jitter
        
        # Cap maximum delay at 30 seconds
        return min(delay, 30.0)
    
    def _get_error_type(self, exception: Exception) -> str:
        """Get error type string for metrics labeling.
        
        Args:
            exception: The exception that occurred
            
        Returns:
            Error type string for metrics
        """
        if isinstance(exception, NoCredentialsError):
            return 'credentials_error'
        elif isinstance(exception, EndpointConnectionError):
            return 'connection_error'
        elif isinstance(exception, ClientError):
            error_code = exception.response.get('Error', {}).get('Code', 'unknown_client_error')
            
            # Map common error codes to categories
            error_mapping = {
                'NoSuchBucket': 'bucket_not_found',
                'AccessDenied': 'permission_denied',
                'Forbidden': 'permission_denied',
                'Throttling': 'throttling',
                'ThrottlingException': 'throttling',
                'RequestTimeout': 'timeout',
                'RequestTimeoutException': 'timeout',
                'InternalError': 'server_error',
                'ServiceUnavailable': 'server_error',
                'SlowDown': 'throttling'
            }
            
            return error_mapping.get(error_code, f'client_error_{error_code.lower()}')
        elif isinstance(exception, BotoCoreError):
            return 'network_error'
        else:
            return 'unknown_error'
    
    def _get_error_code(self, exception: Exception) -> Optional[str]:
        """Get specific error code from exception.
        
        Args:
            exception: The exception that occurred
            
        Returns:
            Error code string or None
        """
        if isinstance(exception, ClientError):
            return exception.response.get('Error', {}).get('Code')
        elif isinstance(exception, NoCredentialsError):
            return 'NoCredentialsError'
        elif isinstance(exception, EndpointConnectionError):
            return 'EndpointConnectionError'
        else:
            return exception.__class__.__name__
    
    def _get_aws_request_id(self, exception: Exception) -> Optional[str]:
        """Get AWS request ID from exception.
        
        Args:
            exception: The exception that occurred
            
        Returns:
            AWS request ID or None
        """
        if isinstance(exception, ClientError):
            return exception.response.get('ResponseMetadata', {}).get('RequestId')
        return None
    
    def _get_http_status(self, exception: Exception) -> Optional[int]:
        """Get HTTP status code from exception.
        
        Args:
            exception: The exception that occurred
            
        Returns:
            HTTP status code or None
        """
        if isinstance(exception, ClientError):
            return exception.response.get('ResponseMetadata', {}).get('HTTPStatusCode')
        return None
    
    def list_objects_by_date(self, bucket: str, prefix: str, days_back: int = 30) -> Dict[str, S3ListResult]:
        """List objects grouped by modification date for flat file structures.
        
        Args:
            bucket: S3 bucket name
            prefix: S3 prefix to list
            days_back: Number of days back to analyze (default: 30)
            
        Returns:
            Dictionary with date strings as keys and S3ListResult as values
        """
        try:
            from datetime import datetime, timezone, timedelta
            
            # Calculate date range
            end_date = datetime.now(timezone.utc)
            start_date = end_date - timedelta(days=days_back)
            
            # Initialize daily buckets
            daily_results = {}
            for i in range(days_back + 1):
                date = start_date + timedelta(days=i)
                date_str = date.strftime('%Y-%m-%d')
                daily_results[date_str] = S3ListResult(
                    file_count=0,
                    total_size_bytes=0,
                    last_modified_timestamp=0.0,
                    expected_file_present=False
                )
            
            # List all objects and group by date
            paginator = self.s3_client.get_paginator('list_objects_v2')
            page_iterator = paginator.paginate(
                Bucket=bucket,
                Prefix=prefix,
                PaginationConfig={'PageSize': 1000}
            )
            
            for page in page_iterator:
                contents = page.get('Contents', [])
                
                for obj in contents:
                    last_modified = obj.get('LastModified')
                    if not last_modified:
                        continue
                    
                    # Check if file is within our date range
                    if last_modified < start_date or last_modified > end_date:
                        continue
                    
                    # Get date string for grouping
                    date_str = last_modified.strftime('%Y-%m-%d')
                    
                    if date_str in daily_results:
                        result = daily_results[date_str]
                        result.file_count += 1
                        result.total_size_bytes += obj.get('Size', 0)
                        result.expected_file_present = True
                        
                        # Update latest timestamp for this day
                        timestamp = last_modified.timestamp()
                        if timestamp > result.last_modified_timestamp:
                            result.last_modified_timestamp = timestamp
            
            logger.debug(f"Grouped {sum(r.file_count for r in daily_results.values())} objects by date for s3://{bucket}/{prefix}")
            return daily_results
            
        except Exception as e:
            error_type = self._get_error_type(e)
            error_code = self._get_error_code(e)
            aws_request_id = self._get_aws_request_id(e)
            http_status = self._get_http_status(e)
            
            log_error(logger, f"Failed to list objects by date in s3://{bucket}/{prefix}: {e}",
                     error_type=error_type, error_code=error_code, component='s3_client',
                     operation='list_objects_by_date', bucket=bucket, prefix=prefix,
                     aws_request_id=aws_request_id, http_status=http_status, exc_info=True)
            return {}

    def test_connection(self, bucket: str) -> bool:
        """Test S3 connection and permissions for a bucket.
        
        Args:
            bucket: S3 bucket name to test
            
        Returns:
            True if connection and permissions are working, False otherwise
        """
        try:
            # Try to list objects with a small limit to test permissions
            self.s3_client.list_objects_v2(Bucket=bucket, MaxKeys=1)
            logger.info(f"S3 connection test successful for bucket: {bucket}")
            return True
        except Exception as e:
            error_type = self._get_error_type(e)
            error_code = self._get_error_code(e)
            aws_request_id = self._get_aws_request_id(e)
            http_status = self._get_http_status(e)
            
            log_error(logger, f"S3 connection test failed for bucket {bucket}: {e}",
                     error_type=error_type, error_code=error_code, component='s3_client',
                     operation='test_connection', bucket=bucket, aws_request_id=aws_request_id,
                     http_status=http_status, exc_info=True)
            return False