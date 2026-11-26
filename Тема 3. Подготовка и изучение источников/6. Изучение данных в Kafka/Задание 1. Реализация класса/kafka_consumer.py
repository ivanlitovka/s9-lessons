from confluent_kafka import Consumer, KafkaException
import json
import signal
import sys

# === Настройки подключения ===
KAFKA_BOOTSTRAP_SERVERS = "rc1a-vcqs0drpfr74mfkk.mdb.yandexcloud.net:9091"
KAFKA_USERNAME = "producer_consumer"
KAFKA_PASSWORD = "KafkaTest2024"  # ← ваш пароль
CA_CERT_PATH = r"E:\RootCA.pem"
TOPIC = "order-service_orders"

def create_consumer():
    config = {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": "student_consumer_group",
        "auto.offset.reset": "earliest",   # читать с начала
        "security.protocol": "SASL_SSL",
        "sasl.mechanism": "SCRAM-SHA-512",
        "sasl.username": KAFKA_USERNAME,
        "sasl.password": KAFKA_PASSWORD,
        "ssl.ca.location": CA_CERT_PATH,
    }
    return Consumer(config)


def main():
    consumer = create_consumer()
    consumer.subscribe([TOPIC])

    print("=" * 60)
    print(f"🎧 Consumer запущен. Слушаю топик: {TOPIC}")
    print("   Жду сообщения... (Ctrl+C для выхода)")
    print("=" * 60)

    # Обработка Ctrl+C
    running = True
    def signal_handler(sig, frame):
        nonlocal running
        running = False
        print("\n\n⏹ Останавливаю consumer...")
    signal.signal(signal.SIGINT, signal_handler)

    try:
        while running:
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                continue

            if msg.error():
                print(f"❌ Ошибка: {msg.error()}")
                continue

            # Получаем данные
            key = msg.key().decode("utf-8") if msg.key() else None
            value = msg.value().decode("utf-8") if msg.value() else None

            print("\n" + "─" * 60)
            print(f"📨 Новое сообщение!")
            print(f"   Topic:     {msg.topic()}")
            print(f"   Partition: {msg.partition()}")
            print(f"   Offset:    {msg.offset()}")
            print(f"   Key:       {key}")
            print(f"   Value:     {value}")

            # Пытаемся распарсить JSON
            if value:
                try:
                    parsed = json.loads(value)
                    print(f"\n   📋 Распарсенный JSON:")
                    for k, v in parsed.items():
                        print(f"      {k}: {v}")
                    
                    if "msg_key" in parsed:
                        print(f"\n   🎯 ЗНАЧЕНИЕ msg_key: {parsed['msg_key']}")
                        print("   ↑ Скопируйте это значение как ответ!")
                except json.JSONDecodeError:
                    pass  # не JSON — уже вывели как строку

            print("─" * 60)

    except KafkaException as e:
        print(f"❌ Kafka ошибка: {e}")
    finally:
        consumer.close()
        print("✅ Consumer остановлен.")


if __name__ == "__main__":
    main()