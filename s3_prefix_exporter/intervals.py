"""Time interval utilities for S3 prefix monitoring."""

import re
from datetime import datetime, timedelta
from typing import List, Optional, Tuple
import logging

logger = logging.getLogger(__name__)


class IntervalParser:
    """Parser for time interval strings like '1d', '2h', '1w'."""
    
    INTERVAL_REGEX = re.compile(r'^(\d+)([hdwmy])$')
    
    @classmethod
    def parse_interval(cls, interval_str: str) -> Optional[timedelta]:
        """Parse interval string to timedelta.
        
        Args:
            interval_str: Interval string like '1d', '2h', '1w', '1m' (month), '1y'
            
        Returns:
            timedelta object or None if invalid
        """
        if not interval_str:
            return None
            
        match = cls.INTERVAL_REGEX.match(interval_str.lower())
        if not match:
            logger.warning(f"Invalid interval format: {interval_str}")
            return None
            
        amount, unit = match.groups()
        amount = int(amount)
        
        if unit == 'h':
            return timedelta(hours=amount)
        elif unit == 'd':
            return timedelta(days=amount)
        elif unit == 'w':
            return timedelta(weeks=amount)
        elif unit == 'm':
            return timedelta(days=amount * 30)  # Approximate month
        elif unit == 'y':
            return timedelta(days=amount * 365)  # Approximate year
        else:
            logger.warning(f"Unknown interval unit: {unit}")
            return None
    
    @classmethod
    def validate_interval(cls, interval_str: str) -> bool:
        """Validate interval string format.
        
        Args:
            interval_str: Interval string to validate
            
        Returns:
            True if valid, False otherwise
        """
        return cls.parse_interval(interval_str) is not None


class IntervalGenerator:
    """Generator for time-based intervals and missing data points."""
    
    def __init__(self, interval_str: str, lookback_periods: int = 7):
        """Initialize interval generator.
        
        Args:
            interval_str: Interval string like '1d', '1h'
            lookback_periods: Number of periods to look back
        """
        self.interval_str = interval_str
        self.interval_delta = IntervalParser.parse_interval(interval_str)
        self.lookback_periods = lookback_periods
        
        if not self.interval_delta:
            raise ValueError(f"Invalid interval format: {interval_str}")
    
    def generate_expected_time_points(self, reference_time: Optional[datetime] = None) -> List[datetime]:
        """Generate list of expected time points based on interval.
        
        Args:
            reference_time: Reference time to generate intervals from (default: now)
            
        Returns:
            List of datetime objects representing expected time points
        """
        if reference_time is None:
            reference_time = datetime.utcnow()
        
        time_points = []
        current_time = reference_time
        
        for _ in range(self.lookback_periods):
            time_points.append(current_time)
            current_time = current_time - self.interval_delta
        
        return sorted(time_points)
    
    def generate_date_based_prefixes(self, base_prefix: str, 
                                   reference_time: Optional[datetime] = None) -> List[str]:
        """Generate date-based prefixes for expected time points.
        
        This method generates prefixes with date patterns that would be expected
        based on the interval configuration.
        
        Args:
            base_prefix: Base prefix pattern (e.g., 'providers/sfr_by_type/type=TVS/')
            reference_time: Reference time to generate dates from (default: now)
            
        Returns:
            List of prefixes with date components
        """
        time_points = self.generate_expected_time_points(reference_time)
        prefixes = []
        
        for time_point in time_points:
            # Generate date-based prefix based on interval type
            if self.interval_delta.days >= 1:
                # Daily or longer intervals - use date format
                date_str = time_point.strftime('%Y-%m-%d')
                prefix = f"{base_prefix}date={date_str}/"
            else:
                # Hourly intervals - use datetime format
                datetime_str = time_point.strftime('%Y-%m-%d-%H')
                prefix = f"{base_prefix}datetime={datetime_str}/"
            
            prefixes.append(prefix)
        
        return prefixes
    
    def extract_time_from_prefix(self, prefix: str) -> Optional[datetime]:
        """Extract datetime from a prefix containing date/time patterns.
        
        Args:
            prefix: S3 prefix that may contain date/time patterns
            
        Returns:
            Extracted datetime or None if no pattern found
        """
        # Look for date patterns like date=2023-12-25
        date_pattern = re.search(r'date=(\d{4}-\d{2}-\d{2})', prefix)
        if date_pattern:
            try:
                return datetime.strptime(date_pattern.group(1), '%Y-%m-%d')
            except ValueError:
                pass
        
        # Look for datetime patterns like datetime=2023-12-25-14
        datetime_pattern = re.search(r'datetime=(\d{4}-\d{2}-\d{2}-\d{2})', prefix)
        if datetime_pattern:
            try:
                return datetime.strptime(datetime_pattern.group(1), '%Y-%m-%d-%H')
            except ValueError:
                pass
        
        # Look for other common date patterns in prefixes
        # Pattern like year=2023/month=12/day=25
        ymd_pattern = re.search(r'year=(\d{4}).*?month=(\d{1,2}).*?day=(\d{1,2})', prefix)
        if ymd_pattern:
            try:
                year, month, day = ymd_pattern.groups()
                return datetime(int(year), int(month), int(day))
            except ValueError:
                pass
        
        return None
    
    def should_generate_missing_data(self, discovered_prefixes: List[str], 
                                   reference_time: Optional[datetime] = None) -> bool:
        """Determine if missing data points should be generated.
        
        Args:
            discovered_prefixes: List of actually discovered prefixes
            reference_time: Reference time for comparison
            
        Returns:
            True if missing data should be generated
        """
        if not self.interval_delta:
            return False
        
        expected_time_points = self.generate_expected_time_points(reference_time)
        discovered_times = set()
        
        # Extract times from discovered prefixes
        for prefix in discovered_prefixes:
            time_point = self.extract_time_from_prefix(prefix)
            if time_point:
                discovered_times.add(time_point.date() if self.interval_delta.days >= 1 else time_point)
        
        # Check if we have gaps
        expected_times = set()
        for time_point in expected_time_points:
            expected_times.add(time_point.date() if self.interval_delta.days >= 1 else time_point)
        
        missing_times = expected_times - discovered_times
        return len(missing_times) > 0


def parse_interval_config(pattern_config: dict) -> Tuple[Optional[str], int]:
    """Parse interval configuration from pattern config.
    
    Args:
        pattern_config: Dictionary containing pattern configuration
        
    Returns:
        Tuple of (interval_string, lookback_periods)
    """
    interval = pattern_config.get('interval')
    lookback = pattern_config.get('interval_lookback', 7)
    
    if interval and not IntervalParser.validate_interval(interval):
        logger.warning(f"Invalid interval format '{interval}', ignoring interval configuration")
        return None, lookback
    
    return interval, lookback
