"""
Practice Scenarios for Real-Time Data Engineering Issues
Run these scenarios to practice handling common production issues
"""
import sys
from pathlib import Path

# Add parent directory to path
sys.path.append(str(Path(__file__).parent.parent))

from src.producers.stream_producer import StreamProducer
from src.consumers.stream_consumer import StreamConsumer
from src.processors.etl_pipeline import ETLPipeline
from src.monitoring.metrics_collector import MetricsCollector

def scenario_1_late_arriving_data():
    """Scenario 1: Handle late-arriving data"""
    print("\n" + "="*60)
    print("SCENARIO 1: Late-Arriving Data")
    print("="*60)
    print("This scenario demonstrates handling data that arrives")
    print("out of order or significantly late.")
    print("\nSteps:")
    print("1. Producer generates events with some delayed timestamps")
    print("2. Consumer detects and handles late arrivals")
    print("3. Metrics show late arrival count")
    
    producer = StreamProducer()
    file_path = producer.produce_to_file(num_events=200, delay_seconds=0.1)
    
    consumer = StreamConsumer()
    consumer.consume_file(file_path, batch_size=50)
    
    print("\n✓ Scenario 1 Complete!")
    print("Check the logs for late arrival handling details.")

def scenario_2_duplicate_detection():
    """Scenario 2: Detect and handle duplicate records"""
    print("\n" + "="*60)
    print("SCENARIO 2: Duplicate Detection")
    print("="*60)
    print("This scenario demonstrates detecting duplicate events")
    print("in the stream.")
    
    producer = StreamProducer()
    # Generate some duplicates
    file_path = producer.produce_to_file(num_events=150, delay_seconds=0.05)
    
    consumer = StreamConsumer()
    consumer.consume_file(file_path, batch_size=30)
    
    print("\n✓ Scenario 2 Complete!")
    print("Check metrics for duplicate count.")

def scenario_3_data_quality_issues():
    """Scenario 3: Handle data quality issues"""
    print("\n" + "="*60)
    print("SCENARIO 3: Data Quality Issues")
    print("="*60)
    print("This scenario demonstrates handling:")
    print("- Missing required fields")
    print("- Invalid data formats")
    print("- Out-of-range values")
    
    producer = StreamProducer()
    file_path = producer.produce_to_file(num_events=200, delay_seconds=0.05)
    
    consumer = StreamConsumer()
    consumer.consume_file(file_path, batch_size=50)
    
    print("\n✓ Scenario 3 Complete!")
    print("Check data/errors/ for failed records.")

def scenario_4_schema_evolution():
    """Scenario 4: Handle schema changes"""
    print("\n" + "="*60)
    print("SCENARIO 4: Schema Evolution")
    print("="*60)
    print("This scenario demonstrates handling schema changes")
    print("in streaming data.")
    
    from src.processors.schema_evolver import SchemaEvolver
    
    evolver = SchemaEvolver()
    
    # Simulate schema changes
    records_v1 = [
        {"id": 1, "name": "Alice", "age": 30},
        {"id": 2, "name": "Bob", "age": 25}
    ]
    
    records_v2 = [
        {"id": 3, "name": "Charlie", "age": 35, "email": "charlie@example.com"},
        {"id": 4, "name": "Diana", "age": 28, "email": "diana@example.com"}
    ]
    
    print("\nProcessing records with schema v1...")
    for record in records_v1:
        normalized = evolver.handle_schema_change(record)
        print(f"Normalized: {normalized}")
    
    print("\nProcessing records with schema v2 (new field: email)...")
    for record in records_v2:
        normalized = evolver.handle_schema_change(record)
        print(f"Normalized: {normalized}")
    
    print("\nSchema History:")
    history = evolver.get_schema_history()
    print(f"Current Version: {history['current_version']}")
    
    print("\n✓ Scenario 4 Complete!")

def scenario_5_full_pipeline():
    """Scenario 5: Complete ETL Pipeline"""
    print("\n" + "="*60)
    print("SCENARIO 5: Complete ETL Pipeline")
    print("="*60)
    print("This scenario runs the complete pipeline:")
    print("1. Produce data")
    print("2. Consume and validate")
    print("3. Transform and load")
    
    # Step 1: Produce
    print("\n[Step 1] Producing data...")
    producer = StreamProducer()
    raw_file = producer.produce_to_file(num_events=300, delay_seconds=0.03)
    
    # Step 2: Consume
    print("\n[Step 2] Consuming and validating...")
    consumer = StreamConsumer()
    consumer.consume_file(raw_file, batch_size=100)
    
    # Step 3: ETL
    print("\n[Step 3] Running ETL pipeline...")
    pipeline = ETLPipeline()
    
    # Find processed file
    processed_files = sorted(
        Path("data/processed").glob("processed_*.jsonl"),
        key=lambda x: x.stat().st_mtime,
        reverse=True
    )
    
    if processed_files:
        pipeline.run(processed_files[0])
    
    print("\n✓ Scenario 5 Complete!")
    print("Check data/processed/ for output files.")

def main():
    """Run practice scenarios"""
    print("\n" + "="*60)
    print("REAL-TIME DATA ENGINEERING PRACTICE SCENARIOS")
    print("="*60)
    
    scenarios = {
        "1": ("Late-Arriving Data", scenario_1_late_arriving_data),
        "2": ("Duplicate Detection", scenario_2_duplicate_detection),
        "3": ("Data Quality Issues", scenario_3_data_quality_issues),
        "4": ("Schema Evolution", scenario_4_schema_evolution),
        "5": ("Complete ETL Pipeline", scenario_5_full_pipeline),
        "all": ("Run All Scenarios", None)
    }
    
    print("\nAvailable Scenarios:")
    for key, (name, _) in scenarios.items():
        print(f"  {key}: {name}")
    
    choice = input("\nSelect scenario (1-5, or 'all'): ").strip().lower()
    
    if choice == "all":
        for key, (name, func) in scenarios.items():
            if func:
                func()
    elif choice in scenarios and scenarios[choice][1]:
        scenarios[choice][1]()
    else:
        print("Invalid choice!")

if __name__ == "__main__":
    main()

