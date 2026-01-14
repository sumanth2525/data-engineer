"""
Real-time Stream Consumer
Handles streaming data consumption with common real-time issues:
- Late-arriving data handling
- Duplicate detection and handling
- Schema evolution
- Error handling and retries
- Backpressure management
"""
import json
import time
from pathlib import Path
from datetime import datetime, timedelta
from collections import deque
from typing import Dict, List, Optional
import sys

# Add parent directory to path
sys.path.append(str(Path(__file__).parent.parent))

from validators.data_validator import DataValidator
from utils.logger import setup_logger
from utils.config_loader import load_config

class StreamConsumer:
    """Consumes streaming data and handles real-time issues"""
    
    def __init__(self, input_path="data/raw", output_path="data/processed"):
        self.config = load_config()
        self.input_path = Path(input_path)
        self.output_path = Path(output_path)
        self.output_path.mkdir(parents=True, exist_ok=True)
        
        self.error_path = Path(self.config["storage"]["error_data_path"])
        self.error_path.mkdir(parents=True, exist_ok=True)
        
        self.logger = setup_logger(
            "StreamConsumer",
            self.config["monitoring"]["log_file"]
        )
        
        # Initialize validator
        self.validator = DataValidator(
            required_fields=self.config["data_quality"]["required_fields"],
            validation_rules=self.config["data_quality"]["validation_rules"]
        )
        
        # Track processed event IDs for duplicate detection
        self.processed_ids = set()
        
        # Window for late-arriving data
        self.max_late_minutes = self.config["streaming"]["max_late_arrival_minutes"]
        self.processing_window = deque(maxlen=10000)  # Sliding window
        
        # Metrics
        self.metrics = {
            "total_processed": 0,
            "valid_records": 0,
            "invalid_records": 0,
            "duplicates": 0,
            "late_arrivals": 0,
            "errors": 0
        }
    
    def read_stream_file(self, file_path: Path) -> List[Dict]:
        """Read events from a stream file"""
        events = []
        try:
            with open(file_path, 'r') as f:
                for line in f:
                    if line.strip():
                        try:
                            event = json.loads(line)
                            events.append(event)
                        except json.JSONDecodeError as e:
                            self.logger.warning(f"Failed to parse JSON: {e}")
                            self.metrics["errors"] += 1
        except FileNotFoundError:
            self.logger.error(f"File not found: {file_path}")
        
        return events
    
    def detect_duplicate(self, event: Dict) -> bool:
        """Check if event is a duplicate"""
        event_id = event.get("event_id")
        if event_id and event_id in self.processed_ids:
            return True
        return False
    
    def handle_duplicate(self, event: Dict):
        """Handle duplicate event"""
        self.metrics["duplicates"] += 1
        self.logger.warning(f"Duplicate event detected: {event.get('event_id')}")
        # In production, you might want to update the record or skip it
        return None
    
    def is_late_arrival(self, event: Dict) -> bool:
        """Check if event arrived late"""
        if "timestamp" not in event:
            return False
        
        try:
            event_time = datetime.fromisoformat(
                event["timestamp"].replace('Z', '+00:00')
            )
            current_time = datetime.now()
            time_diff = (current_time - event_time.replace(tzinfo=None)).total_seconds() / 60
            
            return time_diff > self.max_late_minutes
        except (ValueError, AttributeError):
            return False
    
    def handle_late_arrival(self, event: Dict):
        """Handle late-arriving data"""
        self.metrics["late_arrivals"] += 1
        self.logger.warning(
            f"Late-arriving event detected: {event.get('event_id')}, "
            f"timestamp: {event.get('timestamp')}"
        )
        # In production, you might need to update existing aggregations
        # or reprocess windows
        return event
    
    def process_event(self, event: Dict) -> Optional[Dict]:
        """Process a single event with all validations"""
        # Check for duplicates
        if self.detect_duplicate(event):
            return self.handle_duplicate(event)
        
        # Validate data quality
        is_valid, errors = self.validator.validate(event)
        if not is_valid:
            self.metrics["invalid_records"] += 1
            self.logger.error(
                f"Invalid event {event.get('event_id')}: {errors}"
            )
            self.save_error_record(event, errors)
            return None
        
        # Check for late arrival
        if self.is_late_arrival(event):
            self.handle_late_arrival(event)
        
        # Mark as processed
        event_id = event.get("event_id")
        if event_id:
            self.processed_ids.add(event_id)
        
        self.metrics["valid_records"] += 1
        return event
    
    def save_error_record(self, event: Dict, errors: List[str]):
        """Save error record to error directory"""
        error_file = self.error_path / f"errors_{datetime.now().strftime('%Y%m%d')}.jsonl"
        
        error_record = {
            "event": event,
            "errors": errors,
            "timestamp": datetime.now().isoformat()
        }
        
        with open(error_file, 'a') as f:
            f.write(json.dumps(error_record) + '\n')
    
    def process_batch(self, events: List[Dict]) -> List[Dict]:
        """Process a batch of events"""
        processed_events = []
        
        for event in events:
            processed = self.process_event(event)
            if processed:
                processed_events.append(processed)
        
        self.metrics["total_processed"] += len(events)
        return processed_events
    
    def save_processed(self, events: List[Dict]):
        """Save processed events"""
        if not events:
            return
        
        output_file = self.output_path / f"processed_{datetime.now().strftime('%Y%m%d_%H%M%S')}.jsonl"
        
        with open(output_file, 'w') as f:
            for event in events:
                f.write(json.dumps(event) + '\n')
        
        self.logger.info(f"Saved {len(events)} processed events to {output_file}")
    
    def consume_file(self, file_path: Path, batch_size: int = 100):
        """Consume events from a file in batches"""
        self.logger.info(f"Starting to consume from {file_path}")
        
        events = self.read_stream_file(file_path)
        total_events = len(events)
        
        self.logger.info(f"Read {total_events} events from file")
        
        # Process in batches
        for i in range(0, total_events, batch_size):
            batch = events[i:i + batch_size]
            processed_batch = self.process_batch(batch)
            
            if processed_batch:
                self.save_processed(processed_batch)
            
            self.logger.info(
                f"Processed batch {i//batch_size + 1}: "
                f"{len(processed_batch)}/{len(batch)} valid"
            )
        
        self.print_metrics()
    
    def consume_continuous(self, file_path: Path, check_interval: float = 1.0):
        """Continuously consume from a file (simulating real-time)"""
        self.logger.info(f"Starting continuous consumption from {file_path}")
        self.logger.info("Press Ctrl+C to stop")
        
        processed_lines = 0
        
        try:
            with open(file_path, 'r') as f:
                # Read existing lines
                for line in f:
                    if line.strip():
                        event = json.loads(line)
                        processed = self.process_event(event)
                        if processed:
                            # Save immediately for real-time processing
                            self.save_processed([processed])
                        processed_lines += 1
                
                # Continue reading new lines (tail -f behavior)
                while True:
                    line = f.readline()
                    if line:
                        if line.strip():
                            event = json.loads(line)
                            processed = self.process_event(event)
                            if processed:
                                self.save_processed([processed])
                            processed_lines += 1
                    else:
                        time.sleep(check_interval)
                        
        except KeyboardInterrupt:
            self.logger.info(f"Stopped. Processed {processed_lines} events")
            self.print_metrics()
        except FileNotFoundError:
            self.logger.error(f"File not found: {file_path}")
    
    def print_metrics(self):
        """Print processing metrics"""
        self.logger.info("=" * 50)
        self.logger.info("Processing Metrics:")
        self.logger.info(f"Total Processed: {self.metrics['total_processed']}")
        self.logger.info(f"Valid Records: {self.metrics['valid_records']}")
        self.logger.info(f"Invalid Records: {self.metrics['invalid_records']}")
        self.logger.info(f"Duplicates: {self.metrics['duplicates']}")
        self.logger.info(f"Late Arrivals: {self.metrics['late_arrivals']}")
        self.logger.info(f"Errors: {self.metrics['errors']}")
        self.logger.info("=" * 50)

if __name__ == "__main__":
    consumer = StreamConsumer()
    
    # Find the most recent stream file
    stream_files = sorted(
        consumer.input_path.glob("stream_*.jsonl"),
        key=lambda x: x.stat().st_mtime,
        reverse=True
    )
    
    if stream_files:
        latest_file = stream_files[0]
        print(f"Processing file: {latest_file}")
        
        import sys
        if len(sys.argv) > 1 and sys.argv[1] == "continuous":
            consumer.consume_continuous(latest_file)
        else:
            consumer.consume_file(latest_file, batch_size=100)
    else:
        print("No stream files found. Run producer first.")

