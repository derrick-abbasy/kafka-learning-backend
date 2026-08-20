import psycopg2


def get_connection():
    return psycopg2.connect(
        host="127.0.0.1",
        port=15432,
        database="orders_db",
        user="orders_user",
        password="orders_password"
    )


def create_orders_table():
    connection = get_connection()
    cursor = connection.cursor()

    cursor.execute("""
        CREATE TABLE IF NOT EXISTS orders (
            order_id INTEGER PRIMARY KEY,
            customer VARCHAR(100),
            product VARCHAR(100),
            quantity INTEGER,
            status VARCHAR(50)
        );
    """)

    connection.commit()
    cursor.close()
    connection.close()

    print("Orders table created successfully!")


if __name__ == "__main__":
    create_orders_table()