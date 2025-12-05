import json
import logging
from typing import Any, Optional
from aiokafka import AIOKafkaProducer
from app.config import settings

logger = logging.getLogger(__name__)

class KafkaProducerClient:
    def __init__(self):
        self.producer: Optional[AIOKafkaProducer] = None

    async def start(self):
        self.producer = AIOKafkaProducer(
            bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda v: json.dumps(v).encode("utf-8")
        )
        await self.producer.start()
        logger.info("Kafka Producer started")

    async def stop(self):
        if self.producer:
            await self.producer.stop()
            logger.info("Kafka Producer stopped")

    async def send_message(self, topic: str, value: Any):
        if not self.producer:
            logger.warning("Kafka Producer not initialized")
            return
        try:
            await self.producer.send_and_wait(topic, value)
            logger.info(f"Sent to {topic}: {value}")
        except Exception as e:
            logger.error(f"Failed to send to Kafka: {e}")

kafka_producer = KafkaProducerClient()
