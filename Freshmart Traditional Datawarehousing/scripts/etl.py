
import psycopg2
from datetime import date

# ---------------------------------
# 1. CONNECT TO SOURCE DATABASE
# ---------------------------------

source_conn = psycopg2.connect(
    host="localhost",
    port="5433",
    database="source_db",
    user="postgres",
    password="source123"
)

# ---------------------------------
# 2. CONNECT TO WAREHOUSE DATABASE
# ---------------------------------

warehouse_conn = psycopg2.connect(
    host="localhost",
    port="5434",
    database="warehouse_db",
    user="postgres",
    password="dw123"
)

try:
    # ---------------------------------
    # 3. EXTRACT SOURCE RECORDS
    # ---------------------------------

    source_cursor = source_conn.cursor()

    source_cursor.execute("""
        SELECT bill_id, customer_name, city,
               category, bill_date, amount
        FROM store_bills
        ORDER BY bill_id;
    """)

    records = source_cursor.fetchall()

    print("Extracted records:", len(records))

    # ---------------------------------
    # 4. TRANSFORM AND LOAD
    # ---------------------------------

    with warehouse_conn:
        with warehouse_conn.cursor() as cursor:

            # Full refresh: clear old warehouse data
            cursor.execute("""
                TRUNCATE TABLE
                    fact_sales,
                    dim_date,
                    dim_city,
                    dim_category
                RESTART IDENTITY;
            """)

            # ---------------------------------
            # 5. LOAD DATE DIMENSION
            # ---------------------------------

            unique_dates = sorted(set(row[4] for row in records))

            date_map = {}

            for bill_date in unique_dates:

                date_key = int(bill_date.strftime("%Y%m%d"))

                cursor.execute("""
                    INSERT INTO dim_date
                    (date_key, full_date, year, month, day)
                    VALUES (%s, %s, %s, %s, %s);
                """, (
                    date_key,
                    bill_date,
                    bill_date.year,
                    bill_date.month,
                    bill_date.day
                ))

                date_map[bill_date] = date_key

            # ---------------------------------
            # 6. LOAD CITY DIMENSION
            # ---------------------------------

            unique_cities = sorted(set(row[2] for row in records))

            city_map = {}

            for city in unique_cities:

                cursor.execute("""
                    INSERT INTO dim_city (city_name)
                    VALUES (%s)
                    RETURNING city_key;
                """, (city,))

                city_map[city] = cursor.fetchone()[0]

            # ---------------------------------
            # 7. LOAD CATEGORY DIMENSION
            # ---------------------------------

            unique_categories = sorted(set(row[3] for row in records))

            category_map = {}

            for category in unique_categories:

                cursor.execute("""
                    INSERT INTO dim_category (category_name)
                    VALUES (%s)
                    RETURNING category_key;
                """, (category,))

                category_map[category] = cursor.fetchone()[0]

            # ---------------------------------
            # 8. LOAD FACT TABLE
            # ---------------------------------

            fact_data = []

            for row in records:

                bill_id, customer, city, category, bill_date, amount = row

                fact_data.append((
                    date_map[bill_date],
                    city_map[city],
                    category_map[category],
                    amount
                ))

            cursor.executemany("""
                INSERT INTO fact_sales
                (date_key, city_key, category_key, amount)
                VALUES (%s, %s, %s, %s);
            """, fact_data)

            print("Date dimension loaded:", len(unique_dates))
            print("City dimension loaded:", len(unique_cities))
            print("Category dimension loaded:", len(unique_categories))
            print("Fact records loaded:", len(fact_data))

    print("\nETL PROCESS COMPLETED SUCCESSFULLY!")

except Exception as e:
    print("ETL ERROR:", e)

finally:
    source_conn.close()
    warehouse_conn.close()
