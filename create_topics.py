import os
from dotenv import load_dotenv
from kafka.admin import KafkaAdminClient, NewTopic

load_dotenv()

USER_SUFFIX = "ri"

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_USERNAME = os.getenv("KAFKA_USERNAME")
KAFKA_PASSWORD = os.getenv("KAFKA_PASSWORD")
KAFKA_SECURITY_PROTOCOL = os.getenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT")
KAFKA_SASL_MECHANISM = os.getenv("KAFKA_SASL_MECHANISM", "PLAIN")

# Створення клієнта Kafka
admin_client = KafkaAdminClient(
  bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
  security_protocol=KAFKA_SECURITY_PROTOCOL,
  sasl_mechanism=KAFKA_SASL_MECHANISM,
  sasl_plain_username=KAFKA_USERNAME,
  sasl_plain_password=KAFKA_PASSWORD
)

num_partitions = 2
replication_factor = 1


topics = ["athlete_event_results", "athlete_enriched_agg"]

new_topics = [
    NewTopic(
      name=f"{topic}_{USER_SUFFIX}",
      num_partitions=num_partitions,
      replication_factor=replication_factor)
    for topic in topics
]

# Створення нового топіку
try:
    admin_client.create_topics(new_topics=new_topics)
    print("Topics created successfully.")
except Exception as e:
    print(f"An error occurred: {e}")

# Перевіряємо список існуючих топіків
print([t for t in admin_client.list_topics() if USER_SUFFIX in t])

# Закриття зв'язку з клієнтом
admin_client.close()
