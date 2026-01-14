# Real-Time Data Engineering Project

A comprehensive data engineering project that practices real-time data processing scenarios and common issues encountered in production environments.

## Project Structure

```
Data Engineer/
├── src/
│   ├── producers/          # Data producers (simulating streaming sources)
│   ├── consumers/          # Streaming consumers
│   ├── processors/        # Data transformation and processing
│   ├── validators/         # Data quality validation
│   └── utils/              # Utility functions
├── data/
│   ├── raw/               # Raw incoming data
│   ├── processed/         # Processed data
│   └── errors/            # Failed records
├── config/                # Configuration files
├── tests/                 # Unit and integration tests
├── monitoring/            # Monitoring and logging
└── docker/               # Docker configurations

```

## Real-Time Issues Covered

1. **Late-Arriving Data**: Handling data that arrives out of order
2. **Duplicate Records**: Detecting and handling duplicate messages
3. **Schema Evolution**: Managing changing data schemas
4. **Data Quality Issues**: Missing values, invalid formats, outliers
5. **Backpressure**: Handling high-volume data streams
6. **Network Failures**: Retry logic and fault tolerance
7. **Rate Limiting**: Throttling data processing
8. **Data Skew**: Uneven data distribution

## Quick Start

### Installation

1. Install dependencies:
```bash
pip install -r requirements.txt
```

2. Run the quick start script to test the complete pipeline:
```bash
python quick_start.py
```

### Individual Components

1. **Run data producer** (generates streaming data):
```bash
python src/producers/stream_producer.py
```

   For continuous production:
```bash
python src/producers/stream_producer.py continuous
```

2. **Run streaming consumer** (processes and validates data):
```bash
python src/consumers/stream_consumer.py
```

   For continuous consumption:
```bash
python src/consumers/stream_consumer.py continuous
```

3. **Run ETL pipeline** (transforms and loads data):
```bash
python src/processors/etl_pipeline.py
```

### Practice Scenarios

Run interactive practice scenarios:
```bash
python examples/practice_scenarios.py
```

This will let you practice:
- Late-arriving data handling
- Duplicate detection
- Data quality issues
- Schema evolution
- Complete ETL pipeline

## Technologies Used

- Python 3.8+
- Pandas (Data processing)
- Kafka-Python (Streaming)
- SQLite (Local storage)
- Logging (Monitoring)

## Practice Scenarios

Each module includes practice scenarios with common real-time issues. Check the individual module documentation for details.

