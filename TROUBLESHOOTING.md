# Troubleshooting Guide

Common issues and solutions for the Data Engineering project.

## Installation Issues

### Issue: ModuleNotFoundError when running scripts

**Solution:**
- Make sure you're running scripts from the project root directory
- Install dependencies: `pip install -r requirements.txt`
- Check that Python can find the modules by adding the project root to PYTHONPATH

### Issue: PyArrow/Parquet errors

**Solution:**
- Parquet support is optional. The pipeline will fall back to CSV if PyArrow is not available
- To enable Parquet: `pip install pyarrow`
- The error is handled gracefully and won't stop the pipeline

## Runtime Issues

### Issue: No stream files found

**Solution:**
- Run the producer first: `python src/producers/stream_producer.py`
- Check that `data/raw/` directory exists and contains `.jsonl` files

### Issue: Permission errors when writing files

**Solution:**
- Ensure you have write permissions in the project directory
- Check that `data/`, `monitoring/` directories can be created
- On Windows, run as administrator if needed

### Issue: High memory usage with large datasets

**Solution:**
- Reduce batch size in `config/config.yaml`:
  ```yaml
  streaming:
    batch_size: 50  # Reduce from 100
  ```
- Process files in smaller chunks
- Use Parquet format for better compression

## Data Quality Issues

### Issue: Many records marked as invalid

**Check:**
1. Review `data/errors/` directory for error details
2. Check validation rules in `config/config.yaml`
3. Verify data producer is generating valid data

### Issue: Duplicates not being detected

**Solution:**
- Check that `event_id` field exists in records
- Verify consumer is tracking processed IDs correctly
- Check logs for duplicate detection messages

### Issue: Late arrivals not detected

**Solution:**
- Adjust `max_late_arrival_minutes` in config
- Check that timestamps are in ISO format
- Verify timezone handling

## Performance Issues

### Issue: Slow processing

**Solutions:**
1. Increase batch size (if memory allows)
2. Reduce delay between events in producer
3. Use Parquet instead of CSV for storage
4. Process files in parallel (advanced)

### Issue: Consumer falling behind

**Solutions:**
1. Increase batch size
2. Reduce validation complexity
3. Implement backpressure handling
4. Scale horizontally (multiple consumers)

## Monitoring Issues

### Issue: Logs not appearing

**Solution:**
- Check `monitoring/logs/` directory exists
- Verify write permissions
- Check log level in config (set to DEBUG for more details)

### Issue: Metrics not updating

**Solution:**
- Ensure metrics collector is being called
- Check metrics file path in config
- Verify JSON serialization is working

## Common Real-Time Issues Practice

### Late-Arriving Data
- **Symptom:** Records arrive with old timestamps
- **Practice:** Run scenario 1, check late arrival detection
- **Solution:** Implement windowing and late data handling

### Duplicate Records
- **Symptom:** Same event_id processed multiple times
- **Practice:** Run scenario 2, verify duplicate detection
- **Solution:** Maintain processed ID set, skip duplicates

### Schema Changes
- **Symptom:** New fields appear in records
- **Practice:** Run scenario 4, test schema evolution
- **Solution:** Use schema registry, normalize records

### Data Quality Issues
- **Symptom:** Many validation errors
- **Practice:** Run scenario 3, review error records
- **Solution:** Implement data quality checks, handle gracefully

## Getting Help

1. Check logs in `monitoring/logs/pipeline.log`
2. Review error records in `data/errors/`
3. Check metrics in `monitoring/metrics/metrics.json`
4. Review configuration in `config/config.yaml`

