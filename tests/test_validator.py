"""
Simple test for data validator
"""
import sys
from pathlib import Path

sys.path.append(str(Path(__file__).parent.parent / "src"))

from validators.data_validator import DataValidator

def test_validator():
    """Test basic validation"""
    validator = DataValidator(
        required_fields=["user_id", "timestamp", "event_type"]
    )
    
    # Valid record
    valid_record = {
        "user_id": "user123",
        "timestamp": "2024-01-01T12:00:00",
        "event_type": "purchase",
        "amount": 100.50
    }
    
    is_valid, errors = validator.validate(valid_record)
    assert is_valid, f"Valid record failed: {errors}"
    print("✓ Valid record test passed")
    
    # Invalid record (missing field)
    invalid_record = {
        "user_id": "user123",
        "event_type": "purchase"
        # Missing timestamp
    }
    
    is_valid, errors = validator.validate(invalid_record)
    assert not is_valid, "Invalid record should fail validation"
    assert len(errors) > 0, "Should have validation errors"
    print("✓ Invalid record test passed")
    
    print("\nAll tests passed!")

if __name__ == "__main__":
    test_validator()

