"""
Schema Evolution Handler
Handles schema changes in streaming data
"""
import json
from typing import Dict, List, Set
from datetime import datetime
from pathlib import Path
import sys

sys.path.append(str(Path(__file__).parent.parent))
from utils.logger import setup_logger

class SchemaEvolver:
    """Handles schema evolution in streaming data"""
    
    def __init__(self):
        self.logger = setup_logger("SchemaEvolver")
        self.known_schemas = {}
        self.schema_versions = {}
        self.current_version = "v1"
    
    def detect_schema(self, record: Dict) -> Dict:
        """Detect schema of a record"""
        schema = {
            "fields": list(record.keys()),
            "field_types": {k: type(v).__name__ for k, v in record.items()}
        }
        return schema
    
    def compare_schemas(self, schema1: Dict, schema2: Dict) -> Dict:
        """Compare two schemas and return differences"""
        fields1 = set(schema1.get("fields", []))
        fields2 = set(schema2.get("fields", []))
        
        added_fields = fields2 - fields1
        removed_fields = fields1 - fields2
        
        type_changes = {}
        common_fields = fields1 & fields2
        for field in common_fields:
            type1 = schema1.get("field_types", {}).get(field)
            type2 = schema2.get("field_types", {}).get(field)
            if type1 != type2:
                type_changes[field] = {"old": type1, "new": type2}
        
        return {
            "added_fields": list(added_fields),
            "removed_fields": list(removed_fields),
            "type_changes": type_changes,
            "is_compatible": len(removed_fields) == 0 and len(type_changes) == 0
        }
    
    def normalize_record(self, record: Dict, target_schema: Dict) -> Dict:
        """Normalize record to target schema"""
        normalized = {}
        target_fields = set(target_schema.get("fields", []))
        
        # Copy existing fields
        for field in target_fields:
            if field in record:
                normalized[field] = record[field]
            else:
                # Handle missing fields (could set default or None)
                normalized[field] = None
        
        # Add new fields that don't exist in target schema
        for field, value in record.items():
            if field not in target_fields:
                normalized[f"_{field}"] = value  # Prefix with _ for new fields
        
        return normalized
    
    def handle_schema_change(self, record: Dict) -> Dict:
        """Handle schema change in a record"""
        record_schema = self.detect_schema(record)
        schema_key = str(sorted(record_schema["fields"]))
        
        if schema_key not in self.known_schemas:
            # New schema detected
            self.logger.warning(f"New schema detected: {record_schema['fields']}")
            
            if self.current_version in self.known_schemas:
                comparison = self.compare_schemas(
                    self.known_schemas[self.current_version],
                    record_schema
                )
                
                self.logger.info(f"Schema changes: {comparison}")
                
                if not comparison["is_compatible"]:
                    # Create new schema version
                    new_version = f"v{len(self.known_schemas) + 1}"
                    self.schema_versions[new_version] = {
                        "schema": record_schema,
                        "changes": comparison,
                        "first_seen": datetime.now().isoformat()
                    }
                    self.current_version = new_version
            
            self.known_schemas[schema_key] = record_schema
        
        # Normalize to current schema
        if self.current_version in self.schema_versions:
            target_schema = self.schema_versions[self.current_version]["schema"]
        else:
            target_schema = record_schema
        
        normalized = self.normalize_record(record, target_schema)
        normalized["_schema_version"] = self.current_version
        
        return normalized
    
    def get_schema_history(self) -> Dict:
        """Get schema evolution history"""
        return {
            "current_version": self.current_version,
            "schemas": self.schema_versions,
            "known_schemas": self.known_schemas
        }

