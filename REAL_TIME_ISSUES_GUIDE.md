# Real-Time Data Engineering Issues - Practice Guide

This guide explains the common real-time issues you'll practice in this project and how they're handled.

## 1. Late-Arriving Data

### What is it?
Data that arrives significantly later than expected, often after processing windows have closed.

### Why it happens?
- Network delays
- System failures and retries
- Different processing speeds across partitions
- Clock skew between systems

### How we handle it:
```python
# In stream_consumer.py
def is_late_arrival(self, event: Dict) -> bool:
    event_time = datetime.fromisoformat(event["timestamp"])
    time_diff = (current_time - event_time).total_seconds() / 60
    return time_diff > self.max_late_minutes
```

### Practice:
- Run scenario 1 to see late arrivals detected
- Adjust `max_late_arrival_minutes` in config
- Observe how late data is logged and handled

### Production Solutions:
- Watermarking (e.g., Apache Flink)
- Sliding windows with late data handling
- Reprocessing windows when late data arrives
- Separate late data streams

---

## 2. Duplicate Records

### What is it?
The same event processed multiple times, often due to:
- Network retries
- Consumer restarts
- At-least-once delivery semantics

### Why it happens?
- Producer retries after network failure
- Consumer crashes and restarts from checkpoint
- Multiple consumers processing same partition

### How we handle it:
```python
# Track processed event IDs
self.processed_ids = set()

def detect_duplicate(self, event: Dict) -> bool:
    event_id = event.get("event_id")
    return event_id in self.processed_ids
```

### Practice:
- Run scenario 2 to see duplicate detection
- Check metrics for duplicate count
- Observe how duplicates are skipped

### Production Solutions:
- Idempotent processing
- Exactly-once semantics (Kafka transactions)
- Deduplication windows
- Bloom filters for large-scale deduplication

---

## 3. Schema Evolution

### What is it?
Changes to data structure over time:
- New fields added
- Fields removed
- Data types changed

### Why it happens?
- Application updates
- New features added
- Data model improvements

### How we handle it:
```python
# In schema_evolver.py
def handle_schema_change(self, record: Dict) -> Dict:
    record_schema = self.detect_schema(record)
    # Compare with known schemas
    # Normalize to current schema
    return normalized_record
```

### Practice:
- Run scenario 4 to see schema evolution
- Add new fields to producer
- Observe how schema changes are detected

### Production Solutions:
- Schema registry (Confluent Schema Registry)
- Backward/forward compatibility rules
- Versioned schemas
- Schema migration strategies

---

## 4. Data Quality Issues

### What is it?
Data that doesn't meet quality standards:
- Missing required fields
- Invalid formats
- Out-of-range values
- Null values where not allowed

### Why it happens?
- Source system bugs
- Manual data entry errors
- Integration issues
- Legacy system limitations

### How we handle it:
```python
# In data_validator.py
def validate(self, record: Dict) -> Tuple[bool, List[str]]:
    errors = []
    # Check required fields
    # Validate types
    # Check constraints
    return is_valid, errors
```

### Practice:
- Run scenario 3 to see validation in action
- Check `data/errors/` for failed records
- Modify validation rules in config

### Production Solutions:
- Data quality frameworks (Great Expectations, Deequ)
- Automated validation pipelines
- Data profiling and monitoring
- Alerting on quality degradation

---

## 5. Backpressure

### What is it?
When data arrives faster than it can be processed, causing:
- Memory pressure
- Processing delays
- System instability

### Why it happens?
- Sudden traffic spikes
- Slow downstream systems
- Inefficient processing logic
- Resource constraints

### How we handle it:
```python
# Batch processing to control throughput
def process_batch(self, events: List[Dict], batch_size: int = 100):
    # Process in controlled batches
    # Prevents memory overflow
```

### Practice:
- Increase producer rate
- Observe consumer lag
- Adjust batch sizes

### Production Solutions:
- Rate limiting
- Dynamic scaling
- Backpressure-aware processing
- Circuit breakers

---

## 6. Network Failures & Retries

### What is it?
Temporary failures in network or systems requiring retry logic.

### Why it happens?
- Network partitions
- Service outages
- Timeout issues
- Resource exhaustion

### How we handle it:
```python
# In etl_pipeline.py
def run_with_retry(self, file_path: Path):
    for attempt in range(1, self.retry_attempts + 1):
        try:
            # Process data
        except Exception as e:
            if attempt < self.retry_attempts:
                time.sleep(self.retry_delay)
                # Retry
```

### Practice:
- Simulate failures
- Observe retry behavior
- Check retry configuration

### Production Solutions:
- Exponential backoff
- Circuit breakers
- Dead letter queues
- Idempotent operations

---

## 7. Rate Limiting

### What is it?
Controlling the rate of data processing to avoid overwhelming systems.

### Why it's needed?
- API rate limits
- Database connection limits
- Cost control
- Fair resource sharing

### How we handle it:
```python
# Configurable delays
producer.produce_to_file(num_events=1000, delay_seconds=0.1)
consumer.consume_file(file_path, batch_size=100)
```

### Practice:
- Adjust producer delay
- Modify batch sizes
- Observe throughput changes

### Production Solutions:
- Token bucket algorithm
- Sliding window rate limiting
- Distributed rate limiting (Redis)
- Adaptive rate limiting

---

## 8. Data Skew

### What is it?
Uneven distribution of data across partitions or keys, causing:
- Hot partitions
- Uneven processing load
- Some consumers idle while others overloaded

### Why it happens?
- Natural data distribution (e.g., popular users)
- Poor partitioning strategy
- Key selection issues

### Practice:
- Observe user_id distribution
- Check processing times per batch
- Analyze data patterns

### Production Solutions:
- Better partitioning strategies
- Salting keys
- Dynamic repartitioning
- Load balancing

---

## Monitoring & Observability

### Key Metrics to Track:

1. **Throughput**
   - Events per second
   - Processing rate
   - Lag metrics

2. **Data Quality**
   - Validation success rate
   - Error rate by type
   - Duplicate rate

3. **Latency**
   - End-to-end latency
   - Processing time
   - Late arrival rate

4. **Errors**
   - Error rate
   - Error types
   - Retry success rate

### How to Monitor:

```python
# Check metrics
from src.monitoring.metrics_collector import MetricsCollector
collector = MetricsCollector()
collector.print_metrics()

# Check logs
tail -f monitoring/logs/pipeline.log

# Check error records
ls data/errors/
```

---

## Best Practices

1. **Idempotency**: Make operations idempotent so retries are safe
2. **Monitoring**: Always monitor key metrics
3. **Error Handling**: Have clear error handling strategies
4. **Testing**: Test failure scenarios regularly
5. **Documentation**: Document data schemas and contracts
6. **Alerting**: Set up alerts for critical issues
7. **Backpressure**: Design systems to handle backpressure gracefully
8. **Schema Management**: Use schema registries for schema evolution

---

## Next Steps

1. Run all practice scenarios
2. Modify configurations to see different behaviors
3. Add your own validation rules
4. Experiment with different data patterns
5. Scale up to larger datasets
6. Integrate with real streaming systems (Kafka, Kinesis)

