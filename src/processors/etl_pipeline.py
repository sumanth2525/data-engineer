"""
ETL Pipeline
Extract, Transform, Load pipeline with error handling and retry logic
"""
import json
import time
from pathlib import Path
from datetime import datetime
from typing import Dict, List, Optional
import sys

sys.path.append(str(Path(__file__).parent.parent))

import pandas as pd
from utils.logger import setup_logger
from utils.config_loader import load_config
from validators.data_validator import DataValidator

class ETLPipeline:
    """ETL Pipeline with transformation logic"""
    
    def __init__(self):
        self.config = load_config()
        self.logger = setup_logger(
            "ETLPipeline",
            self.config["monitoring"]["log_file"]
        )
        
        self.validator = DataValidator(
            required_fields=self.config["data_quality"]["required_fields"]
        )
        
        self.processed_path = Path(self.config["storage"]["processed_data_path"])
        self.processed_path.mkdir(parents=True, exist_ok=True)
        
        self.retry_attempts = self.config["processing"]["retry_attempts"]
        self.retry_delay = self.config["processing"]["retry_delay_seconds"]
    
    def extract(self, file_path: Path) -> List[Dict]:
        """Extract data from source file"""
        self.logger.info(f"Extracting data from {file_path}")
        
        records = []
        try:
            with open(file_path, 'r') as f:
                for line_num, line in enumerate(f, 1):
                    if line.strip():
                        try:
                            record = json.loads(line)
                            records.append(record)
                        except json.JSONDecodeError as e:
                            self.logger.warning(
                                f"Failed to parse line {line_num}: {e}"
                            )
        except Exception as e:
            self.logger.error(f"Extraction failed: {e}")
            raise
        
        self.logger.info(f"Extracted {len(records)} records")
        return records
    
    def transform(self, records: List[Dict]) -> pd.DataFrame:
        """Transform data"""
        self.logger.info(f"Transforming {len(records)} records")
        
        if not records:
            return pd.DataFrame()
        
        # Convert to DataFrame
        df = pd.DataFrame(records)
        
        # Data transformations
        transformations_applied = []
        
        # 1. Parse timestamp
        if 'timestamp' in df.columns:
            df['timestamp'] = pd.to_datetime(df['timestamp'], errors='coerce')
            df['date'] = df['timestamp'].dt.date
            df['hour'] = df['timestamp'].dt.hour
            transformations_applied.append("timestamp_parsing")
        
        # 2. Handle missing values
        if 'amount' in df.columns:
            df['amount'] = pd.to_numeric(df['amount'], errors='coerce')
            df['amount'].fillna(0, inplace=True)
            transformations_applied.append("missing_amount_handling")
        
        # 3. Add derived fields
        if 'amount' in df.columns:
            df['amount_category'] = pd.cut(
                df['amount'],
                bins=[0, 50, 200, 500, float('inf')],
                labels=['Low', 'Medium', 'High', 'Very High']
            )
            transformations_applied.append("amount_categorization")
        
        # 4. Aggregate by user
        if 'user_id' in df.columns and 'amount' in df.columns:
            user_stats = df.groupby('user_id').agg({
                'amount': ['sum', 'mean', 'count']
            }).reset_index()
            user_stats.columns = ['user_id', 'total_amount', 'avg_amount', 'transaction_count']
            transformations_applied.append("user_aggregation")
        
        self.logger.info(f"Transformations applied: {transformations_applied}")
        return df
    
    def load(self, df: pd.DataFrame, output_name: str = None):
        """Load transformed data"""
        if df.empty:
            self.logger.warning("No data to load")
            return
        
        if output_name is None:
            output_name = f"etl_output_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
        
        # Save as CSV
        csv_path = self.processed_path / f"{output_name}.csv"
        df.to_csv(csv_path, index=False)
        self.logger.info(f"Saved CSV to {csv_path}")
        
        # Save as Parquet (more efficient for large datasets) - optional
        try:
            parquet_path = self.processed_path / f"{output_name}.parquet"
            df.to_parquet(parquet_path, index=False, engine='pyarrow')
            self.logger.info(f"Saved Parquet to {parquet_path}")
            return csv_path, parquet_path
        except ImportError:
            self.logger.warning("PyArrow not available, skipping Parquet export")
            return csv_path, None
        except Exception as e:
            self.logger.warning(f"Failed to save Parquet: {e}")
            return csv_path, None
    
    def run_with_retry(self, file_path: Path):
        """Run ETL pipeline with retry logic"""
        for attempt in range(1, self.retry_attempts + 1):
            try:
                self.logger.info(f"ETL Pipeline attempt {attempt}/{self.retry_attempts}")
                
                # Extract
                records = self.extract(file_path)
                
                # Validate
                validation_results = self.validator.validate_batch(records)
                self.logger.info(
                    f"Validation: {validation_results['valid']} valid, "
                    f"{validation_results['invalid']} invalid"
                )
                
                # Filter valid records
                valid_records = [
                    r for r in records
                    if self.validator.validate(r)[0]
                ]
                
                # Transform
                df = self.transform(valid_records)
                
                # Load
                output_name = f"etl_{file_path.stem}"
                self.load(df, output_name)
                
                self.logger.info("ETL Pipeline completed successfully")
                return True
                
            except Exception as e:
                self.logger.error(f"ETL Pipeline attempt {attempt} failed: {e}")
                
                if attempt < self.retry_attempts:
                    self.logger.info(f"Retrying in {self.retry_delay} seconds...")
                    time.sleep(self.retry_delay)
                else:
                    self.logger.error("ETL Pipeline failed after all retry attempts")
                    raise
        
        return False
    
    def run(self, file_path: Path):
        """Run complete ETL pipeline"""
        self.logger.info("Starting ETL Pipeline")
        return self.run_with_retry(file_path)

if __name__ == "__main__":
    pipeline = ETLPipeline()
    
    # Find processed files from consumer
    processed_path = Path("data/processed")
    jsonl_files = sorted(
        processed_path.glob("processed_*.jsonl"),
        key=lambda x: x.stat().st_mtime,
        reverse=True
    )
    
    if jsonl_files:
        latest_file = jsonl_files[0]
        print(f"Running ETL on: {latest_file}")
        pipeline.run(latest_file)
    else:
        print("No processed files found. Run consumer first.")

