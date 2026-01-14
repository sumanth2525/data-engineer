"""
Real-time Data Producer
Simulates streaming data with various real-time issues:
- Late-arriving data
- Duplicate records
- Schema changes
- Data quality issues
"""
import json
import random
import time
from datetime import datetime, timedelta
from pathlib import Path
import uuid

class StreamProducer:
    """Produces streaming data with realistic issues"""
    
    def __init__(self, output_path="data/raw"):
        self.output_path = Path(output_path)
        self.output_path.mkdir(parents=True, exist_ok=True)
        self.message_ids = set()  # Track for duplicate generation
        
    def generate_event(self, event_type="purchase", include_issues=True):
        """Generate a single event"""
        event = {
            "event_id": str(uuid.uuid4()),
            "user_id": f"user_{random.randint(1, 1000)}",
            "timestamp": datetime.now().isoformat(),
            "event_type": event_type,
            "amount": round(random.uniform(10, 1000), 2),
            "product_id": f"prod_{random.randint(1, 50)}",
            "session_id": str(uuid.uuid4())
        }
        
        # Introduce real-time issues
        if include_issues:
            issue_type = random.choice([
                "normal", "late_arrival", "duplicate", 
                "missing_field", "invalid_data", "schema_change"
            ])
            
            if issue_type == "late_arrival" and random.random() < 0.1:
                # Late-arriving data (5-20 minutes late)
                delay_minutes = random.randint(5, 20)
                event["timestamp"] = (datetime.now() - timedelta(minutes=delay_minutes)).isoformat()
                event["_is_late"] = True
                
            elif issue_type == "duplicate" and random.random() < 0.05:
                # Duplicate record
                if self.message_ids:
                    event["event_id"] = random.choice(list(self.message_ids))
                    event["_is_duplicate"] = True
                    
            elif issue_type == "missing_field" and random.random() < 0.08:
                # Missing required field
                event.pop(random.choice(["user_id", "timestamp", "amount"]))
                event["_has_missing_field"] = True
                
            elif issue_type == "invalid_data" and random.random() < 0.07:
                # Invalid data format
                event["amount"] = "invalid_amount"
                event["_has_invalid_data"] = True
                
            elif issue_type == "schema_change" and random.random() < 0.05:
                # Schema change (new field)
                event["new_field"] = "new_value"
                event["_schema_changed"] = True
        
        self.message_ids.add(event["event_id"])
        return event
    
    def produce_to_file(self, num_events=1000, delay_seconds=0.1):
        """Produce events to file (simulating Kafka topic)"""
        output_file = self.output_path / f"stream_{datetime.now().strftime('%Y%m%d_%H%M%S')}.jsonl"
        
        print(f"Producing {num_events} events to {output_file}")
        
        with open(output_file, 'w') as f:
            for i in range(num_events):
                event = self.generate_event()
                f.write(json.dumps(event) + '\n')
                
                if (i + 1) % 100 == 0:
                    print(f"Produced {i + 1}/{num_events} events")
                
                time.sleep(delay_seconds)
        
        print(f"Production complete. File: {output_file}")
        return output_file
    
    def produce_continuous(self, delay_seconds=1):
        """Continuously produce events (for real-time simulation)"""
        output_file = self.output_path / f"stream_continuous_{datetime.now().strftime('%Y%m%d_%H%M%S')}.jsonl"
        
        print(f"Starting continuous production to {output_file}")
        print("Press Ctrl+C to stop")
        
        try:
            with open(output_file, 'w') as f:
                event_count = 0
                while True:
                    event = self.generate_event()
                    f.write(json.dumps(event) + '\n')
                    f.flush()  # Ensure immediate write
                    event_count += 1
                    
                    if event_count % 10 == 0:
                        print(f"Produced {event_count} events...")
                    
                    time.sleep(delay_seconds)
        except KeyboardInterrupt:
            print(f"\nStopped. Total events produced: {event_count}")
            return output_file

if __name__ == "__main__":
    producer = StreamProducer()
    
    # Choose production mode
    import sys
    if len(sys.argv) > 1 and sys.argv[1] == "continuous":
        producer.produce_continuous(delay_seconds=0.5)
    else:
        producer.produce_to_file(num_events=500, delay_seconds=0.05)

