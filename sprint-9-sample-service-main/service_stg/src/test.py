import json
import os
import sys
from datetime import datetime

# Добавляем src в путь для импортов
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from lib.kafka_connect import KafkaConsumer
import logging

# Настройка логгирования
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

def main():
    logger.info("=" * 80)
    logger.info("ДИАГНОСТИКА СТРУКТУРЫ СООБЩЕНИЯ ИЗ KAFKA")
    logger.info("=" * 80)

    # Настройки
    KAFKA_HOST = "rc1a-vcqs0drpfr74mfkk.mdb.yandexcloud.net"
    KAFKA_PORT = 9091
    KAFKA_USER = "producer_consumer"
    KAFKA_PASSWORD = "KafkaTest2024"
    KAFKA_TOPIC = "order-service_orders"
    KAFKA_GROUP = ""
    CERT_PATH = r"E:\RootCA.pem"

    # Создаём consumer
    logger.info("\n🔧 Создаём KafkaConsumer...")
    consumer = KafkaConsumer(
        host=KAFKA_HOST,
        port=KAFKA_PORT,
        user=KAFKA_USER,
        password=KAFKA_PASSWORD,
        topic=KAFKA_TOPIC,
        group=KAFKA_GROUP,
        cert_path=CERT_PATH
    )
    logger.info("✅ KafkaConsumer создан")

    # Читаем одно сообщение
    logger.info("\n📨 Читаем сообщение из Kafka...")
    msg = consumer.consume()

    if msg is None:
        logger.error("❌ Сообщение не получено (None)")
        return

    logger.info("\n" + "=" * 80)
    logger.info("СТРУКТУРА ПОЛУЧЕННОГО СООБЩЕНИЯ:")
    logger.info("=" * 80)

    # Выводим полное сообщение
    print("\n📋 Полное сообщение:")
    print(json.dumps(msg, indent=2, ensure_ascii=False))

    # Выводим ключи верхнего уровня
    print("\n🔑 Ключи верхнего уровня:")
    for key in msg.keys():
        print(f"   - {key}: {type(msg[key]).__name__}")

    # Проверяем наличие object_id
    print("\n🔍 Проверка наличия 'object_id':")
    if 'object_id' in msg:
        print(f"   ✅ object_id найден: {msg['object_id']}")
    else:
        print("   ❌ object_id НЕ найден")

        # Ищем похожие поля
        print("\n🔎 Ищем похожие поля:")
        for key in msg.keys():
            if 'id' in key.lower() or 'object' in key.lower():
                print(f"   - {key}: {msg[key]}")

    logger.info("\n" + "=" * 80)
    logger.info("ДИАГНОСТИКА ЗАВЕРШЕНА")
    logger.info("=" * 80)

if __name__ == "__main__":
    main()
