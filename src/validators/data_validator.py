"""
Data Quality Validator
Handles validation of incoming data and identifies quality issues
"""
from datetime import datetime
from typing import Dict, List, Tuple, Optional
import json

class DataValidator:
    """Validates data quality and identifies issues"""
    
    def __init__(self, required_fields=None, validation_rules=None):
        self.required_fields = required_fields or ["user_id", "timestamp", "event_type"]
        self.validation_rules = validation_rules or {}
        self.validation_errors = []
        
    def validate(self, record: Dict) -> Tuple[bool, List[str]]:
        """
        Validate a single record
        Returns: (is_valid, list_of_errors)
        """
        errors = []
        
        # Check required fields
        for field in self.required_fields:
            if field not in record:
                errors.append(f"Missing required field: {field}")
        
        # Validate field types and constraints
        if "user_id" in record:
            if not isinstance(record["user_id"], str) or len(record["user_id"]) == 0:
                errors.append("Invalid user_id: must be non-empty string")
        
        if "timestamp" in record:
            try:
                datetime.fromisoformat(record["timestamp"].replace('Z', '+00:00'))
            except (ValueError, AttributeError):
                errors.append("Invalid timestamp format")
        
        if "amount" in record:
            try:
                amount = float(record["amount"])
                if amount < 0:
                    errors.append("Amount cannot be negative")
                if amount > 1000000:
                    errors.append("Amount exceeds maximum limit")
            except (ValueError, TypeError):
                errors.append("Invalid amount: must be numeric")
        
        is_valid = len(errors) == 0
        return is_valid, errors
    
    def validate_batch(self, records: List[Dict]) -> Dict:
        """Validate a batch of records"""
        results = {
            "total": len(records),
            "valid": 0,
            "invalid": 0,
            "errors": []
        }
        
        for idx, record in enumerate(records):
            is_valid, errors = self.validate(record)
            
            if is_valid:
                results["valid"] += 1
            else:
                results["invalid"] += 1
                results["errors"].append({
                    "index": idx,
                    "record": record,
                    "errors": errors
                })
        
        return results
    
    def detect_duplicates(self, records: List[Dict], key_field="event_id") -> List[Dict]:
        """Detect duplicate records based on key field"""
        seen = set()
        duplicates = []
        
        for record in records:
            key_value = record.get(key_field)
            if key_value:
                if key_value in seen:
                    duplicates.append(record)
                else:
                    seen.add(key_value)
        
        return duplicates
    
    def detect_late_arrivals(self, records: List[Dict], 
                           max_late_minutes=15) -> List[Dict]:
        """Detect records that arrived late"""
        late_records = []
        current_time = datetime.now()
        
        for record in records:
            if "timestamp" in record:
                try:
                    record_time = datetime.fromisoformat(
                        record["timestamp"].replace('Z', '+00:00')
                    )
                    time_diff = (current_time - record_time.replace(tzinfo=None)).total_seconds() / 60
                    
                    if time_diff > max_late_minutes:
                        late_records.append({
                            **record,
                            "_late_by_minutes": time_diff
                        })
                except (ValueError, AttributeError):
                    continue
        
        return late_records

