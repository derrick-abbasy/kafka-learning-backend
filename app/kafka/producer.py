from kafka import KafkaProducer
import json


producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)


def publish_order(order):
    producer.send("orders-v2", value=order)
    producer.flush()

    print("Order sent successfully!")
    print(order)


if __name__ == "__main__":

    orders = [
        {
            "order_id": 1,
            "customer": "Derrick",
            "product": "Laptop",
            "quantity": 2,
            "status": "pending"
        },
        {
            "order_id": 2,
            "customer": "Alice",
            "product": "Phone",
            "quantity": 1,
            "status": "pending"
        },
        {
            "order_id": 3,
            "customer": "Bob",
            "product": "Keyboard",
            "quantity": 3,
            "status": "pending"
        }
    ]

    for order in orders:
        publish_order(order)

    producer.close()