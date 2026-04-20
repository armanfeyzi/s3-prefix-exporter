# S3 Prefix Exporter

A Prometheus exporter that monitors S3 buckets for specific path patterns and exposes metrics about file counts, sizes, and freshness.

## Configuration

The exporter can be configured via YAML file and environment variables:

### YAML Configuration (config.yaml)
```yaml
patterns:
  - pattern: "s3://bucket/prefix/*"
  - pattern: "s3://bucket/date=.*/"
  # Pattern with interval configuration for missing data handling
  - pattern: "s3://example-bucket/logs/date=.*/"
    interval: "1d"           # Time interval: 1d (daily), 1h (hourly), 1w (weekly)
    interval_lookback: 7     # Number of intervals to look back for missing data

cache_ttl: 300
poll_interval: 600
mode: "poller"
max_prefixes_per_pattern: 200
aws_region: "us-east-1"
log_level: "INFO"
port: 8080
```

### Environment Variables
- `CONFIG_FILE`: Path to configuration file (default: config.yaml)
- `S3_PATTERNS`: Comma-separated list of S3 patterns
- `CACHE_TTL`: Cache TTL in seconds
- `POLL_INTERVAL`: Polling interval in seconds
- `MODE`: Operating mode (poller/probe)
- `MAX_PREFIXES_PER_PATTERN`: Maximum prefixes per pattern
- `AWS_REGION`: AWS region
- `LOG_LEVEL`: Logging level
- `PORT`: HTTP server port

## Pattern Types

1. **Exact**: `s3://bucket/path/` - Direct prefix monitoring
2. **Wildcard**: `s3://bucket/path/*` - One-level directory discovery
3. **Regex**: `s3://bucket/date=.*/` - Regex pattern matching
4. **Flat**: `s3://bucket/path/*` - Flat file structure monitoring

## Interval Feature for Missing Data

The exporter supports generating zero-value metrics for missing time-based data points. This is particularly useful for time-series patterns where you expect regular data intervals (daily, hourly, etc.) but some periods may have no data in S3.

### How It Works

1. **Pattern Discovery**: The exporter first discovers actual prefixes that exist in S3
2. **Missing Data Detection**: For patterns with intervals, it generates expected time-based prefixes based on the interval
3. **Zero Metrics**: For missing time periods, it creates metrics with zero values instead of having gaps
4. **Grafana Compatibility**: This ensures continuous time-series data for Grafana dashboards, enabling proper "status history" graphs

### Supported Interval Formats

- `1h`, `2h`, `24h` - Hourly intervals
- `1d`, `2d`, `7d` - Daily intervals  
- `1w`, `2w` - Weekly intervals
- `1m` - Monthly intervals (approximate, 30 days)
- `1y` - Yearly intervals (approximate, 365 days)

### Example Use Case

For a pattern like `s3://example-bucket/logs/date=.*/` with `interval: "1d"`:

- **Without interval**: Only days with actual data show up in metrics
- **With interval**: All days in the lookback period show up, missing days have 0 values

This creates a complete time series perfect for Grafana status history visualizations.

## Installation

```bash
pip install -r requirements.txt
python setup.py install
```

## Usage

```bash
# Run with default config
s3-prefix-exporter

# Run with custom config
s3-prefix-exporter --config /path/to/config.yaml

# Override settings
s3-prefix-exporter --mode probe --port 9090 --log-level DEBUG
```

## Development

This project follows a modular architecture with clear separation of concerns:

- **models.py**: Core data structures
- **config.py**: Configuration management with YAML and environment support
- **logging_config.py**: Structured JSON logging
- **main.py**: Application entry point and CLI handling

The implementation is designed to be extended with additional modules for S3 operations, caching, metrics collection, and HTTP serving.
