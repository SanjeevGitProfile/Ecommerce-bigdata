import duckdb

con = duckdb.connect("ecommerce.db")

con.execute("""
    CREATE TABLE products (
        id INTEGER,
        name VARCHAR,
        price DOUBLE
    )
""")

con.execute("""
    INSERT INTO products VALUES
    (1, 'Laptop', 55000),
    (2, 'Mobile', 25000)
""")

print(
    con.execute("""
        SELECT * FROM products
    """).fetchall()
)

con.close()
