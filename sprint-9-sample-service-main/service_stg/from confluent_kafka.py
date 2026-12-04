from confluent_kafka.admin import AdminClient

config = {
    'bootstrap.servers': 'rc1a-vcqs0drpfr74mfkk.mdb.yandexcloud.net:9091',
    'security.protocol': 'SASL_SSL',
    'ssl.ca.location': r'E:\RootCA.pem',
    'sasl.mechanism': 'SCRAM-SHA-512',
    'sasl.username': 'producer_consumer',
    'sasl.password': 'KafkaTest2024',
}

admin = AdminClient(config)
metadata = admin.list_topics()

print("Топики в Kafka:")
for topic in metadata.topics:
    print(f"  - {topic}")