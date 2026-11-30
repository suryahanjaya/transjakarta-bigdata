
import psycopg2

try:
    connection = psycopg2.connect(
        host="localhost",
        port=5432,
        database="transjakarta",
        user="postgres",
        password="postgres"
    )

    cursor = connection.cursor()

    cursor.execute("""
        SELECT
            current_database(),
            current_user,
            version();
    """)

    result = cursor.fetchone()

    print("PostgreSQL connection successful!")
    print("Database:", result[0])
    print("User:", result[1])
    print("Version:", result[2])

    cursor.close()
    connection.close()

except Exception as error:
    print("Connection failed:", error)
