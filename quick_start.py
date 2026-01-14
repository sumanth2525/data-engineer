"""
Quick Start Script
Run this to quickly test the data engineering pipeline
"""
import sys
from pathlib import Path

# Add src to path
sys.path.append(str(Path(__file__).parent / "src"))

from src.producers.stream_producer import StreamProducer
from src.consumers.stream_consumer import StreamConsumer
from src.processors.etl_pipeline import ETLPipeline

def main():
    print("="*60)
    print("DATA ENGINEERING PROJECT - QUICK START")
    print("="*60)
    
    print("\n[Step 1/3] Producing streaming data...")
    producer = StreamProducer()
    raw_file = producer.produce_to_file(num_events=200, delay_seconds=0.05)
    print(f"✓ Produced data to: {raw_file}")
    
    print("\n[Step 2/3] Consuming and validating data...")
    consumer = StreamConsumer()
    consumer.consume_file(raw_file, batch_size=50)
    print("✓ Data consumed and validated")
    
    print("\n[Step 3/3] Running ETL pipeline...")
    pipeline = ETLPipeline()
    
    # Find the most recent processed file
    processed_files = sorted(
        Path("data/processed").glob("processed_*.jsonl"),
        key=lambda x: x.stat().st_mtime if x.exists() else 0,
        reverse=True
    )
    
    if processed_files:
        pipeline.run(processed_files[0])
        print("✓ ETL pipeline completed")
    else:
        print("⚠ No processed files found")
    
    print("\n" + "="*60)
    print("QUICK START COMPLETE!")
    print("="*60)
    print("\nNext steps:")
    print("1. Check data/processed/ for output files")
    print("2. Check data/errors/ for failed records")
    print("3. Check monitoring/logs/ for detailed logs")
    print("4. Run 'python examples/practice_scenarios.py' for more scenarios")

if __name__ == "__main__":
    main()

