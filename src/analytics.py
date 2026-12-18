import duckdb

con = duckdb.connect('warehouse.duckdb')

query = """
    SELECT 
        symbol, 
        COUNT(*) as total_trades, 
        SUM(volume) as total_volume 
    FROM trades 
    GROUP BY symbol
"""

print("\n rapports Data Warehouse:\n")
con.sql(query).show()