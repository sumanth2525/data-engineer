"""Configuration loader utility"""
import yaml
import os
from pathlib import Path

def load_config(config_file="config/config.yaml"):
    """Load configuration from YAML file"""
    base_dir = Path(__file__).parent.parent.parent
    config_path = base_dir / config_file
    
    with open(config_path, 'r') as f:
        config = yaml.safe_load(f)
    
    return config

def get_config_value(config, *keys):
    """Get nested config value using dot notation"""
    value = config
    for key in keys:
        value = value[key]
    return value

