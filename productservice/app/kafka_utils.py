import asyncio
import json
import logging
from typing import Any, Optional
from aiokafka import AIOKafkaProducer, AIOKafkaConsumer
from app.config import settings

logger = logging.getLogger(__name__)

class KafkaProducerClient:
    def __init__(self):
        self.producer: Optional[AIOKafkaProducer] = None

    async def start(self):
        try:
            self.producer = AIOKafkaProducer(
                bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode("utf-8")
            )
            await self.producer.start()
            logger.info("Kafka Producer started")
        except Exception as e:
            logger.error(f"Failed to start Kafka Producer: {e}")
            self.producer = None

    async def stop(self):
        if self.producer:
            await self.producer.stop()
            logger.info("Kafka Producer stopped")

    async def send_message(self, topic: str, value: Any):
        if not self.producer:
            logger.warning("Kafka Producer is not initialized. Message not sent.")
            return
        try:
            await self.producer.send_and_wait(topic, value)
            logger.info(f"Message sent to topic {topic}: {value}")
        except Exception as e:
            logger.error(f"Failed to send message to Kafka: {e}")

kafka_producer = KafkaProducerClient()

# Simple Consumer Example (can be expanded)
class KafkaConsumerClient:
    def __init__(self, topic: str, group_id: str):
        self.topic = topic
        self.group_id = group_id
        self.consumer: Optional[AIOKafkaConsumer] = None
        self.running = False

    async def start(self):
        self.consumer = AIOKafkaConsumer(
            self.topic,
            bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
            group_id=self.group_id,
            value_deserializer=lambda x: json.loads(x.decode("utf-8")),
            auto_offset_reset="earliest"
        )
        await self.consumer.start()
        self.running = True
        logger.info(f"Kafka Consumer started for topic {self.topic}")
        asyncio.create_task(self.consume())

    async def consume(self):
        try:
            async for msg in self.consumer:
                if not self.running:
                    break
                logger.info(f"Consumed: {msg.value}")
                # Process message here
        except Exception as e:
            logger.error(f"Consumer error: {e}")
        finally:
            logger.info("Consumer loop finished")

    async def stop(self):
        self.running = False
        if self.consumer:
            await self.consumer.stop()
            logger.info("Kafka Consumer stopped")
