"""
Metrics Collector
Collects and reports pipeline metrics
"""
import json
from pathlib import Path
from datetime import datetime
from typing import Dict
from collections import defaultdict

class MetricsCollector:
    """Collects metrics from data pipeline"""
    
    def __init__(self, metrics_file="monitoring/metrics/metrics.json"):
        self.metrics_file = Path(metrics_file)
        self.metrics_file.parent.mkdir(parents=True, exist_ok=True)
        
        self.metrics = {
            "timestamp": datetime.now().isoformat(),
            "throughput": {
                "events_per_second": 0,
                "total_events": 0
            },
            "data_quality": {
                "valid_records": 0,
                "invalid_records": 0,
                "duplicates": 0,
                "late_arrivals": 0
            },
            "processing": {
                "success_rate": 0.0,
                "error_rate": 0.0,
                "avg_processing_time": 0.0
            },
            "errors": defaultdict(int)
        }
    
    def record_event(self, event_type: str, metadata: Dict = None):
        """Record an event"""
        if event_type == "processed":
            self.metrics["throughput"]["total_events"] += 1
        elif event_type == "valid":
            self.metrics["data_quality"]["valid_records"] += 1
        elif event_type == "invalid":
            self.metrics["data_quality"]["invalid_records"] += 1
        elif event_type == "duplicate":
            self.metrics["data_quality"]["duplicates"] += 1
        elif event_type == "late_arrival":
            self.metrics["data_quality"]["late_arrivals"] += 1
        elif event_type == "error":
            error_type = metadata.get("error_type", "unknown") if metadata else "unknown"
            self.metrics["errors"][error_type] += 1
    
    def calculate_throughput(self, time_window_seconds: int = 60):
        """Calculate events per second"""
        total = self.metrics["throughput"]["total_events"]
        if time_window_seconds > 0:
            self.metrics["throughput"]["events_per_second"] = total / time_window_seconds
    
    def calculate_success_rate(self):
        """Calculate success rate"""
        total = self.metrics["throughput"]["total_events"]
        valid = self.metrics["data_quality"]["valid_records"]
        
        if total > 0:
            self.metrics["processing"]["success_rate"] = valid / total
            self.metrics["processing"]["error_rate"] = 1 - (valid / total)
    
    def save_metrics(self):
        """Save metrics to file"""
        self.metrics["timestamp"] = datetime.now().isoformat()
        self.calculate_success_rate()
        
        # Convert defaultdict to dict for JSON serialization
        metrics_dict = json.loads(json.dumps(self.metrics))
        
        with open(self.metrics_file, 'w') as f:
            json.dump(metrics_dict, f, indent=2)
    
    def get_metrics(self) -> Dict:
        """Get current metrics"""
        return self.metrics
    
    def print_metrics(self):
        """Print metrics to console"""
        print("=" * 60)
        print("PIPELINE METRICS")
        print("=" * 60)
        print(f"Timestamp: {self.metrics['timestamp']}")
        print(f"\nThroughput:")
        print(f"  Total Events: {self.metrics['throughput']['total_events']}")
        print(f"  Events/Second: {self.metrics['throughput']['events_per_second']:.2f}")
        print(f"\nData Quality:")
        print(f"  Valid: {self.metrics['data_quality']['valid_records']}")
        print(f"  Invalid: {self.metrics['data_quality']['invalid_records']}")
        print(f"  Duplicates: {self.metrics['data_quality']['duplicates']}")
        print(f"  Late Arrivals: {self.metrics['data_quality']['late_arrivals']}")
        print(f"\nProcessing:")
        print(f"  Success Rate: {self.metrics['processing']['success_rate']:.2%}")
        print(f"  Error Rate: {self.metrics['processing']['error_rate']:.2%}")
        if self.metrics['errors']:
            print(f"\nErrors:")
            for error_type, count in self.metrics['errors'].items():
                print(f"  {error_type}: {count}")
        print("=" * 60)

