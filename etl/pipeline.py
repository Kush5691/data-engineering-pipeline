import os
import logging
import asyncio
import httpx
from datetime import datetime
from collections import defaultdict
from typing import Optional
from pydantic import BaseModel, ValidationError
from dotenv import load_dotenv
import psycopg2
from psycopg2.extras import execute_values


load_dotenv()


logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class MarketDataSchema(BaseModel):
    """Schema validation for market data."""
    instrument_id: str
    price: float
    volume: float
    timestamp: str


class ETLPipeline:
    def __init__(self):
        self.api_url = os.getenv("API_BASE_URL", "http://api:8000")
        self.db_host = os.getenv("DB_HOST", "localhost")
        self.db_port = int(os.getenv("DB_PORT", 5432))
        self.db_user = os.getenv("DB_USER", "dataeng")
        self.db_password = os.getenv("DB_PASSWORD", "dataeng_secure_password")
        self.db_name = os.getenv("DB_NAME", "market_data")
        self.poll_interval = int(os.getenv("ETL_POLL_INTERVAL", 5))
        self.retry_attempts = int(os.getenv("ETL_RETRY_ATTEMPTS", 3))
        self.timeout = int(os.getenv("ETL_TIMEOUT", 10))
        
        self.conn = None
        self.stats = {
            "processed": 0,
            "dropped": 0,
            "start_time": None,
            "end_time": None
        }
    
    def connect_db(self):
        """Connect to PostgreSQL database."""
        max_retries = 5
        retry_count = 0
        
        while retry_count < max_retries:
            try:
                self.conn = psycopg2.connect(
                    host=self.db_host,
                    port=self.db_port,
                    user=self.db_user,
                    password=self.db_password,
                    database=self.db_name
                )
                logger.info("Connected to PostgreSQL database")
                return
            except psycopg2.OperationalError as e:
                retry_count += 1
                logger.warning(f"Database connection attempt {retry_count}/{max_retries} failed: {e}")
                if retry_count < max_retries:
                    asyncio.sleep(2)
                else:
                    raise
    
    def create_schema(self):
        """Create the database schema if it doesn't exist."""
        with self.conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS market_data (
                    id SERIAL PRIMARY KEY,
                    instrument_id VARCHAR(50) NOT NULL,
                    price FLOAT NOT NULL,
                    volume FLOAT NOT NULL,
                    timestamp TIMESTAMP NOT NULL,
                    vwap FLOAT,
                    is_outlier BOOLEAN DEFAULT FALSE,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    UNIQUE(instrument_id, timestamp)
                );
            """)
            self.conn.commit()
            logger.info("Schema created/verified")
    
    async def fetch_data(self) -> Optional[list]:
        """Fetch data from the API with retry logic."""
        for attempt in range(self.retry_attempts):
            try:
                async with httpx.AsyncClient(timeout=self.timeout) as client:
                    response = await client.get(f"{self.api_url}/v1/market-data")
                    
                    if response.status_code == 200:
                        return response.json()
                    elif response.status_code == 500:
                        logger.warning(f"API returned 500 error (attempt {attempt + 1}/{self.retry_attempts})")
                        await asyncio.sleep(1)
                    else:
                        logger.error(f"Unexpected status code: {response.status_code}")
                        return None
            except httpx.TimeoutException:
                logger.warning(f"API timeout (attempt {attempt + 1}/{self.retry_attempts})")
                await asyncio.sleep(1)
            except Exception as e:
                logger.error(f"Error fetching data: {e}")
                await asyncio.sleep(1)
        
        logger.error(f"Failed to fetch data after {self.retry_attempts} attempts")
        return None
    
    def validate_data(self, raw_data: list) -> tuple[list, int]:
        """Validate data using Pydantic schema."""
        validated = []
        dropped = 0
        
        for record in raw_data:
            try:
                validated_record = MarketDataSchema(**record)
                validated.append(validated_record.model_dump())
            except ValidationError as e:
                logger.warning(f"Validation failed for record {record}: {e}")
                dropped += 1
        
        return validated, dropped
    
    def calculate_vwap(self, batch: list) -> dict:
        """Calculate Volume Weighted Average Price per instrument."""
        vwap_dict = defaultdict(lambda: {"total_value": 0, "total_volume": 0})
        
        for record in batch:
            instrument = record["instrument_id"]
            vwap_dict[instrument]["total_value"] += record["price"] * record["volume"]
            vwap_dict[instrument]["total_volume"] += record["volume"]
        
        result = {}
        for instrument, values in vwap_dict.items():
            if values["total_volume"] > 0:
                result[instrument] = values["total_value"] / values["total_volume"]
        
        return result
    
    def detect_outliers(self, batch: list, vwap_dict: dict) -> list:
        """Flag records where price deviates by more than 15% from VWAP."""
        threshold = 0.15  # 15%
        
        for record in batch:
            instrument = record["instrument_id"]
            if instrument in vwap_dict:
                vwap = vwap_dict[instrument]
                deviation = abs(record["price"] - vwap) / vwap
                record["is_outlier"] = deviation > threshold
            else:
                record["is_outlier"] = False
        
        return batch
    
    async def load_data(self, batch: list):
        """Load validated data into PostgreSQL."""
        if not batch:
            return
        
        try:
            with self.conn.cursor() as cur:
                insert_query = """
                    INSERT INTO market_data 
                    (instrument_id, price, volume, timestamp, vwap, is_outlier)
                    VALUES %s
                    ON CONFLICT (instrument_id, timestamp) DO NOTHING
                """
                
                data_tuples = [
                    (
                        record["instrument_id"],
                        record["price"],
                        record["volume"],
                        record["timestamp"],
                        record.get("vwap"),
                        record.get("is_outlier", False)
                    )
                    for record in batch
                ]
                
                execute_values(cur, insert_query, data_tuples)
                self.conn.commit()
                logger.info(f"Loaded {len(batch)} records into database")
        except psycopg2.IntegrityError as e:
            logger.info(f"Duplicate records prevented: {e}")
            self.conn.rollback()
        except Exception as e:
            logger.error(f"Error loading data: {e}")
            self.conn.rollback()
    
    def log_stats(self):
        """Log execution statistics."""
        if self.stats["start_time"] and self.stats["end_time"]:
            execution_time = (self.stats["end_time"] - self.stats["start_time"]).total_seconds()
            logger.info(
                f"Execution Stats - Processed: {self.stats['processed']}, "
                f"Dropped: {self.stats['dropped']}, "
                f"Time: {execution_time:.2f}s"
            )
    
    async def run_once(self):
        """Execute one ETL cycle."""
        self.stats["start_time"] = datetime.utcnow()
        
        # Extract
        raw_data = await self.fetch_data()
        if not raw_data:
            logger.error("No data fetched, skipping cycle")
            return
        
        # Validate
        validated_data, dropped = self.validate_data(raw_data)
        self.stats["dropped"] += dropped
        
        if not validated_data:
            logger.warning("All records failed validation")
            return
        
        # Transform
        vwap_dict = self.calculate_vwap(validated_data)
        enriched_data = self.detect_outliers(validated_data, vwap_dict)
        
        # Add VWAP to records
        for record in enriched_data:
            record["vwap"] = vwap_dict.get(record["instrument_id"])
        
        # Load
        await self.load_data(enriched_data)
        self.stats["processed"] += len(enriched_data)
        
        self.stats["end_time"] = datetime.utcnow()
        self.log_stats()
    
    async def run(self):
        """Run the ETL pipeline continuously."""
        try:
            self.connect_db()
            self.create_schema()
            
            logger.info("Starting ETL pipeline")
            
            while True:
                try:
                    await self.run_once()
                except Exception as e:
                    logger.error(f"Error in ETL cycle: {e}")
                
                await asyncio.sleep(self.poll_interval)
        
        except Exception as e:
            logger.error(f"Fatal error in ETL pipeline: {e}")
        finally:
            if self.conn:
                self.conn.close()
                logger.info("Database connection closed")


async def main():
    pipeline = ETLPipeline()
    await pipeline.run()


if __name__ == "__main__":
    asyncio.run(main())
