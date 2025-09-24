import json
import time
import sqlite3
import threading
from datetime import datetime, timezone
from typing import Dict, List, Any, Optional
from dataclasses import dataclass, asdict
from queue import Queue
import logging
import uuid
from abc import ABC, abstractmethod

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

@dataclass
class SensorReading:
    """Data class for standardized sensor readings"""
    sensor_id: str
    sensor_type: str
    timestamp: datetime
    value: float
    unit: str
    location: str
    quality_score: float = 1.0
    metadata: Dict[str, Any] = None
    
    def __post_init__(self):
        if self.metadata is None:
            self.metadata = {}

class SensorInterface(ABC):
    """Abstract base class for different sensor types"""
    
    @abstractmethod
    def read_data(self) -> SensorReading:
        """Read data from sensor and return standardized reading"""
        pass

class TemperatureSensor(SensorInterface):
    """Temperature sensor implementation"""
    
    def __init__(self, sensor_id: str, location: str):
        self.sensor_id = sensor_id
        self.location = location
        
    def read_data(self) -> SensorReading:
        # Simulate temperature reading (replace with actual sensor API call)
        import random
        temperature = round(random.uniform(18.0, 30.0), 2)
        
        return SensorReading(
            sensor_id=self.sensor_id,
            sensor_type="temperature",
            timestamp=datetime.now(timezone.utc),
            value=temperature,
            unit="celsius",
            location=self.location,
            metadata={"calibration_date": "2024-01-01"}
        )

class HumiditySensor(SensorInterface):
    """Humidity sensor implementation"""
    
    def __init__(self, sensor_id: str, location: str):
        self.sensor_id = sensor_id
        self.location = location
        
    def read_data(self) -> SensorReading:
        # Simulate humidity reading
        import random
        humidity = round(random.uniform(30.0, 80.0), 2)
        
        return SensorReading(
            sensor_id=self.sensor_id,
            sensor_type="humidity",
            timestamp=datetime.now(timezone.utc),
            value=humidity,
            unit="percent",
            location=self.location
        )

class PressureSensor(SensorInterface):
    """Pressure sensor implementation"""
    
    def __init__(self, sensor_id: str, location: str):
        self.sensor_id = sensor_id
        self.location = location
        
    def read_data(self) -> SensorReading:
        # Simulate pressure reading
        import random
        pressure = round(random.uniform(980.0, 1020.0), 2)
        
        return SensorReading(
            sensor_id=self.sensor_id,
            sensor_type="pressure",
            timestamp=datetime.now(timezone.utc),
            value=pressure,
            unit="hPa",
            location=self.location
        )

class DataValidator:
    """Validates and cleans sensor data"""
    
    @staticmethod
    def validate_reading(reading: SensorReading) -> bool:
        """Validate sensor reading data"""
        try:
            # Basic validation checks
            if not reading.sensor_id or not reading.sensor_type:
                logger.warning(f"Missing required fields in reading: {reading}")
                return False
                
            # Sensor-specific validation
            if reading.sensor_type == "temperature":
                if not -50 <= reading.value <= 100:  # Reasonable temperature range
                    logger.warning(f"Temperature out of range: {reading.value}")
                    return False
                    
            elif reading.sensor_type == "humidity":
                if not 0 <= reading.value <= 100:
                    logger.warning(f"Humidity out of range: {reading.value}")
                    return False
                    
            elif reading.sensor_type == "pressure":
                if not 800 <= reading.value <= 1200:  # Reasonable pressure range
                    logger.warning(f"Pressure out of range: {reading.value}")
                    return False
                    
            return True
            
        except Exception as e:
            logger.error(f"Validation error: {e}")
            return False
    
    @staticmethod
    def clean_reading(reading: SensorReading) -> SensorReading:
        """Clean and normalize sensor reading"""
        # Round values to appropriate precision
        if reading.sensor_type in ["temperature", "humidity", "pressure"]:
            reading.value = round(reading.value, 2)
            
        # Ensure timestamp is UTC
        if reading.timestamp.tzinfo is None:
            reading.timestamp = reading.timestamp.replace(tzinfo=timezone.utc)
            
        # Calculate quality score based on data freshness and validity
        time_diff = datetime.now(timezone.utc) - reading.timestamp
        freshness_score = max(0.1, 1.0 - (time_diff.total_seconds() / 3600))  # Decay over 1 hour
        reading.quality_score = min(1.0, freshness_score)
        
        return reading

class DatabaseManager:
    """Manages database operations for sensor data storage"""
    
    def __init__(self, db_path: str = "sensor_data.db"):
        self.db_path = db_path
        self.init_database()
        
    def init_database(self):
        """Initialize database schema"""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS sensor_readings (
                id TEXT PRIMARY KEY,
                sensor_id TEXT NOT NULL,
                sensor_type TEXT NOT NULL,
                timestamp TEXT NOT NULL,
                value REAL NOT NULL,
                unit TEXT NOT NULL,
                location TEXT NOT NULL,
                quality_score REAL NOT NULL,
                metadata TEXT,
                created_at TEXT NOT NULL
            )
        """)
        
        cursor.execute("""
            CREATE INDEX IF NOT EXISTS idx_sensor_timestamp 
            ON sensor_readings(sensor_id, timestamp)
        """)
        
        conn.commit()
        conn.close()
        
    def store_reading(self, reading: SensorReading) -> bool:
        """Store sensor reading in database"""
        try:
            conn = sqlite3.connect(self.db_path)
            cursor = conn.cursor()
            
            reading_id = str(uuid.uuid4())
            cursor.execute("""
                INSERT INTO sensor_readings 
                (id, sensor_id, sensor_type, timestamp, value, unit, location, 
                 quality_score, metadata, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                reading_id,
                reading.sensor_id,
                reading.sensor_type,
                reading.timestamp.isoformat(),
                reading.value,
                reading.unit,
                reading.location,
                reading.quality_score,
                json.dumps(reading.metadata),
                datetime.now(timezone.utc).isoformat()
            ))
            
            conn.commit()
            conn.close()
            return True
            
        except Exception as e:
            logger.error(f"Database storage error: {e}")
            return False
    
    def get_recent_readings(self, sensor_id: str = None, limit: int = 100) -> List[Dict]:
        """Retrieve recent sensor readings"""
        try:
            conn = sqlite3.connect(self.db_path)
            cursor = conn.cursor()
            
            if sensor_id:
                cursor.execute("""
                    SELECT * FROM sensor_readings 
                    WHERE sensor_id = ? 
                    ORDER BY timestamp DESC 
                    LIMIT ?
                """, (sensor_id, limit))
            else:
                cursor.execute("""
                    SELECT * FROM sensor_readings 
                    ORDER BY timestamp DESC 
                    LIMIT ?
                """, (limit,))
            
            columns = [desc[0] for desc in cursor.description]
            results = [dict(zip(columns, row)) for row in cursor.fetchall()]
            
            conn.close()
            return results
            
        except Exception as e:
            logger.error(f"Database retrieval error: {e}")
            return []

class SensorDataIngestionModule:
    """Main sensor data ingestion module"""
    
    def __init__(self, db_path: str = "sensor_data.db"):
        self.sensors: List[SensorInterface] = []
        self.data_queue = Queue()
        self.db_manager = DatabaseManager(db_path)
        self.validator = DataValidator()
        self.running = False
        self.collection_thread = None
        self.processing_thread = None
        self.collection_interval = 5  # seconds
        
    def add_sensor(self, sensor: SensorInterface):
        """Add a sensor to the ingestion system"""
        self.sensors.append(sensor)
        logger.info(f"Added sensor: {sensor.__class__.__name__}")
        
    def start_ingestion(self):
        """Start the data ingestion process"""
        self.running = True
        
        # Start data collection thread
        self.collection_thread = threading.Thread(target=self._collect_data)
        self.collection_thread.daemon = True
        self.collection_thread.start()
        
        # Start data processing thread
        self.processing_thread = threading.Thread(target=self._process_data)
        self.processing_thread.daemon = True
        self.processing_thread.start()
        
        logger.info("Sensor data ingestion started")
        
    def stop_ingestion(self):
        """Stop the data ingestion process"""
        self.running = False
        
        if self.collection_thread:
            self.collection_thread.join(timeout=5)
        if self.processing_thread:
            self.processing_thread.join(timeout=5)
            
        logger.info("Sensor data ingestion stopped")
        
    def _collect_data(self):
        """Collect data from all sensors"""
        while self.running:
            try:
                for sensor in self.sensors:
                    reading = sensor.read_data()
                    self.data_queue.put(reading)
                    
                time.sleep(self.collection_interval)
                
            except Exception as e:
                logger.error(f"Data collection error: {e}")
                time.sleep(1)
                
    def _process_data(self):
        """Process data from the queue"""
        while self.running:
            try:
                if not self.data_queue.empty():
                    reading = self.data_queue.get(timeout=1)
                    
                    # Validate the reading
                    if self.validator.validate_reading(reading):
                        # Clean and normalize the reading
                        cleaned_reading = self.validator.clean_reading(reading)
                        
                        # Store in database
                        if self.db_manager.store_reading(cleaned_reading):
                            logger.info(f"Stored reading: {cleaned_reading.sensor_id} = {cleaned_reading.value} {cleaned_reading.unit}")
                        else:
                            logger.error(f"Failed to store reading: {cleaned_reading}")
                    else:
                        logger.warning(f"Invalid reading rejected: {reading}")
                        
            except Exception as e:
                if "Empty" not in str(e):  # Ignore queue empty exceptions
                    logger.error(f"Data processing error: {e}")
                time.sleep(0.1)
    
    def get_sensor_status(self) -> Dict[str, Any]:
        """Get current status of the ingestion system"""
        return {
            "running": self.running,
            "sensor_count": len(self.sensors),
            "queue_size": self.data_queue.qsize(),
            "collection_interval": self.collection_interval
        }
    
    def get_analytics(self) -> Dict[str, Any]:
        """Get basic analytics from stored data"""
        try:
            recent_readings = self.db_manager.get_recent_readings(limit=1000)
            
            if not recent_readings:
                return {"message": "No data available"}
            
            # Group by sensor type
            sensor_stats = {}
            for reading in recent_readings:
                sensor_type = reading['sensor_type']
                if sensor_type not in sensor_stats:
                    sensor_stats[sensor_type] = {
                        'count': 0,
                        'avg_value': 0,
                        'min_value': float('inf'),
                        'max_value': float('-inf'),
                        'avg_quality': 0
                    }
                
                stats = sensor_stats[sensor_type]
                stats['count'] += 1
                stats['min_value'] = min(stats['min_value'], reading['value'])
                stats['max_value'] = max(stats['max_value'], reading['value'])
                stats['avg_value'] = ((stats['avg_value'] * (stats['count'] - 1)) + reading['value']) / stats['count']
                stats['avg_quality'] = ((stats['avg_quality'] * (stats['count'] - 1)) + reading['quality_score']) / stats['count']
            
            return {
                "total_readings": len(recent_readings),
                "sensor_statistics": sensor_stats,
                "last_reading_time": recent_readings[0]['timestamp'] if recent_readings else None
            }
            
        except Exception as e:
            logger.error(f"Analytics error: {e}")
            return {"error": str(e)}

def main():
    """Example usage of the sensor data ingestion module"""
    
    # Create the ingestion module
    ingestion_module = SensorDataIngestionModule()
    
    # Add various sensors
    temp_sensor1 = TemperatureSensor("TEMP_001", "Building_A_Room_101")
    temp_sensor2 = TemperatureSensor("TEMP_002", "Building_A_Room_102")
    humidity_sensor = HumiditySensor("HUM_001", "Building_A_Lobby")
    pressure_sensor = PressureSensor("PRESS_001", "Building_A_Rooftop")
    
    ingestion_module.add_sensor(temp_sensor1)
    ingestion_module.add_sensor(temp_sensor2)
    ingestion_module.add_sensor(humidity_sensor)
    ingestion_module.add_sensor(pressure_sensor)
    
    try:
        # Start data ingestion
        ingestion_module.start_ingestion()
        
        # Let it run for a demonstration period
        print("Sensor data ingestion running... Press Ctrl+C to stop")
        print(f"System status: {ingestion_module.get_sensor_status()}")
        
        # Demonstrate real-time monitoring
        for i in range(12):  # Run for about 1 minute
            time.sleep(5)
            status = ingestion_module.get_sensor_status()
            print(f"Queue size: {status['queue_size']}, Sensors: {status['sensor_count']}")
            
            if i % 4 == 0:  # Show analytics every 20 seconds
                analytics = ingestion_module.get_analytics()
                print(f"Analytics: {analytics}")
        
    except KeyboardInterrupt:
        print("\nStopping sensor data ingestion...")
    finally:
        ingestion_module.stop_ingestion()
        print("Ingestion stopped. Final analytics:")
        print(ingestion_module.get_analytics())

if __name__ == "__main__":
    main()