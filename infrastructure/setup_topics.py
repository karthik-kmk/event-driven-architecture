
from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

BOOTSTRAP_SERVERS = "localhost:9092"

TOPICS = [
    "order.created",
    "order.confirmed",
    "order.cancelled",
    "payment.completed",
    "payment.failed",
    "payment.refunded",
    "inventory.reserved",
    "inventory.rejected",
    "inventory.released",
]


def setup_topics():
    admin = AdminClient({
        "bootstrap.servers": BOOTSTRAP_SERVERS
    })

    topics = [
        NewTopic(
            topic,
            num_partitions=3,
            replication_factor=1,
            config={
                "retention.ms": "604800000",
                "cleanup.policy": "delete",
            },
        )
        for topic in TOPICS
    ]

    futures = admin.create_topics(
        topics,
        operation_timeout=10,
        request_timeout=15,
    )

    for topic, future in futures.items():
        try:
            future.result()
            print(f"Created: {topic}")

        except KafkaException as exc:
            error = exc.args[0]

            if error.code() == KafkaError.TOPIC_ALREADY_EXISTS:
                print(f"Already exists: {topic}")
            else:
                raise


if __name__ == "__main__":
    setup_topics()
