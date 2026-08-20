import json
from kafka import KafkaConsumer

from app.database import get_connection


consumer = KafkaConsumer(
    "orders-v2",
    bootstrap_servers="localhost:9092",
    value_deserializer=lambda x: json.loads(x.decode("utf-8")),
    auto_offset_reset="earliest",
    group_id="order-processing-service"
)

print("Order Processing Service started...")
print("Waiting for orders...")


for message in consumer:
    order = message.value

    print("\n==============================")
    print("New order received")

    print(f"Order ID: {order['order_id']}")
    print(f"Customer: {order['customer']}")
    print(f"Product: {order['product']}")
    print(f"Quantity: {order['quantity']}")

    # --------------------------------
    # STEP 1: Set status to PROCESSING
    # --------------------------------

    order["status"] = "PROCESSING"

    print(f"Status: {order['status']}")

    # --------------------------------
    # STEP 2: Save order to PostgreSQL
    # --------------------------------

    connection = get_connection()
    cursor = connection.cursor()

    cursor.execute(
        """
        INSERT INTO orders (
            order_id,
            customer,
            product,
            quantity,
            status
        )
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (order_id)
        DO UPDATE SET
            customer = EXCLUDED.customer,
            product = EXCLUDED.product,
            quantity = EXCLUDED.quantity,
            status = EXCLUDED.status;
        """,
        (
            order["order_id"],
            order["customer"],
            order["product"],
            order["quantity"],
            order["status"]
        )
    )

    connection.commit()

    cursor.close()
    connection.close()

    print("Order saved to PostgreSQL with status PROCESSING.")

    # --------------------------------
    # STEP 3: Process the order
    # --------------------------------

    order["status"] = "PROCESSED"

    print(f"Status: {order['status']}")

    # --------------------------------
    # STEP 4: Update PostgreSQL
    # --------------------------------

    connection = get_connection()
    cursor = connection.cursor()

    cursor.execute(
        """
        UPDATE orders
        SET status = %s
        WHERE order_id = %s;
        """,
        (
            order["status"],
            order["order_id"]
        )
    )

    connection.commit()

    cursor.close()
    connection.close()

    print("Order updated in PostgreSQL with status PROCESSED.")

    print("==============================")