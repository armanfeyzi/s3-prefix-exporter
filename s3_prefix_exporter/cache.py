"""TTL cache implementation for S3 Prefix Exporter."""

import time
import threading
import logging
from dataclasses import dataclass
from typing import Dict, Optional
from .models import S3ListResult
from .logging_config import log_error, log_warning

logger = logging.getLogger(__name__)


@dataclass
class CacheEntry:
    """A cache entry with TTL support."""
    data: S3ListResult
    timestamp: float
    ttl: int
    
    def is_expired(self) -> bool:
        """Check if this cache entry has expired."""
        return time.time() > (self.timestamp + self.ttl)


class TTLCache:
    """Thread-safe in-memory TTL cache for S3 listing results."""
    
    def __init__(self):
        """Initialize empty cache with thread lock."""
        self._cache: Dict[str, CacheEntry] = {}
        self._lock = threading.RLock()
    
    def _generate_key(self, bucket: str, prefix: str) -> str:
        """Generate cache key for bucket/prefix combination."""
        return f"{bucket}:{prefix}"
    
    def get(self, bucket: str, prefix: str) -> Optional[S3ListResult]:
        """
        Get cached data for bucket/prefix combination.
        
        Returns None if not cached or expired.
        """
        try:
            key = self._generate_key(bucket, prefix)
            
            with self._lock:
                entry = self._cache.get(key)
                if entry is None:
                    return None
                
                if entry.is_expired():
                    # Remove expired entry
                    del self._cache[key]
                    return None
                
                return entry.data
        except Exception as e:
            log_error(logger, f"Error getting cache entry for {bucket}:{prefix}: {e}",
                     error_type='cache_get_error', component='cache',
                     operation='get', bucket=bucket, prefix=prefix, exc_info=True)
            return None
    
    def set(self, bucket: str, prefix: str, data: S3ListResult, ttl: int):
        """
        Store data in cache with TTL.
        
        Args:
            bucket: S3 bucket name
            prefix: S3 prefix path
            data: S3ListResult to cache
            ttl: Time to live in seconds
        """
        try:
            key = self._generate_key(bucket, prefix)
            entry = CacheEntry(
                data=data,
                timestamp=time.time(),
                ttl=ttl
            )
            
            with self._lock:
                self._cache[key] = entry
        except Exception as e:
            log_error(logger, f"Error setting cache entry for {bucket}:{prefix}: {e}",
                     error_type='cache_set_error', component='cache',
                     operation='set', bucket=bucket, prefix=prefix, exc_info=True)
    
    def is_expired(self, bucket: str, prefix: str) -> bool:
        """
        Check if cache entry is expired without removing it.
        
        Returns True if expired or not found.
        """
        key = self._generate_key(bucket, prefix)
        
        with self._lock:
            entry = self._cache.get(key)
            if entry is None:
                return True
            
            return entry.is_expired()
    
    def cleanup_expired(self) -> int:
        """
        Remove all expired entries from cache.
        
        Returns:
            Number of entries removed
        """
        try:
            removed_count = 0
            
            with self._lock:
                # Create list of keys to avoid modifying dict during iteration
                keys_to_remove = []
                
                for key, entry in self._cache.items():
                    if entry.is_expired():
                        keys_to_remove.append(key)
                
                for key in keys_to_remove:
                    del self._cache[key]
                    removed_count += 1
            
            return removed_count
        except Exception as e:
            log_error(logger, f"Error during cache cleanup: {e}",
                     error_type='cache_cleanup_error', component='cache',
                     operation='cleanup_expired', exc_info=True)
            return 0
    
    def clear(self):
        """Clear all cache entries."""
        with self._lock:
            self._cache.clear()
    
    def size(self) -> int:
        """Get current number of cache entries."""
        with self._lock:
            return len(self._cache)
    
    def get_stats(self) -> Dict[str, int]:
        """
        Get cache statistics.
        
        Returns:
            Dictionary with cache stats including size and expired count
        """
        with self._lock:
            total_entries = len(self._cache)
            expired_entries = sum(1 for entry in self._cache.values() if entry.is_expired())
            
            return {
                'total_entries': total_entries,
                'expired_entries': expired_entries,
                'active_entries': total_entries - expired_entries
            }