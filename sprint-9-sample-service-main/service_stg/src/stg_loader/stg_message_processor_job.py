import json
from datetime import datetime
from logging import Logger

from lib.kafka_connect import KafkaConsumer, KafkaProducer
from lib.redis import RedisClient
from stg_loader.repository.stg_repository import StgRepository


class StgMessageProcessor:
    def __init__(self,
                 consumer: KafkaConsumer,
                 producer: KafkaProducer,
                 redis_client: RedisClient,
                 stg_repository: StgRepository,
                 batch_size: int,
                 logger: Logger) -> None:
        self._consumer = consumer
        self._producer = producer
        self._redis = redis_client
        self._stg_repository = stg_repository
        self._batch_size = batch_size
        self._logger = logger

    def run(self) -> None:
        self._logger.info(f"{datetime.utcnow()}: START")

        for _ in range(self._batch_size):
            msg = self._consumer.consume()
            if msg is None:
                break

            # Пропускаем тестовые сообщения (без object_id)
            if "object_id" not in msg:
                continue

            # 1. Сохраняем в STG
            object_id = msg["object_id"]
            object_type = msg["object_type"]
            payload = msg["payload"]
            
            # sent_dttm приходит как строка — конвертируем в datetime
            sent_dttm_str = msg.get("sent_dttm", datetime.utcnow().isoformat())
            sent_dttm = datetime.fromisoformat(sent_dttm_str)

            self._stg_repository.order_events_insert(
                object_id=object_id,
                object_type=object_type,
                sent_dttm=sent_dttm,
                payload=json.dumps(payload)
            )

            # 2. Обогащаем из Redis
            user_id = payload["user"]["id"]
            user_data = self._redis.get(user_id)

            restaurant_id = payload["restaurant"]["id"]
            restaurant_data = self._redis.get(restaurant_id)

            # Обогащаем продукты (ищем в меню ресторана)
            enriched_products = []
            for order_item in payload["order_items"]:
                product_id = order_item["id"]
                
                # Ищем продукт в меню ресторана
                product_info = None
                for menu_item in restaurant_data.get("menu", []):  # ← исправлено
                    if menu_item["_id"] == product_id:
                        product_info = menu_item
                        break

                enriched_products.append({
                    "id": product_id,
                    "price": order_item["price"],
                    "quantity": order_item["quantity"],
                    "name": product_info["name"] if product_info else order_item.get("name", ""),
                    "category": product_info["category"] if product_info else ""
                })

            # 3. Формируем выходное сообщение
            enriched_message = {
                "object_id": object_id,
                "object_type": object_type,
                "payload": {
                    "id": object_id,
                    "date": payload["date"],
                    "cost": payload["cost"],
                    "payment": payload["payment"],
                    "status": payload["final_status"],
                    "restaurant": {
                        "id": restaurant_id,
                        "name": restaurant_data.get("name", "")
                    },
                    "user": {
                        "id": user_id,
                        "name": user_data.get("name", "")
                    },
                    "products": enriched_products
                }
            }

            # 4. Отправляем в Kafka
            self._producer.produce(enriched_message)

        self._logger.info(f"{datetime.utcnow()}: FINISH")