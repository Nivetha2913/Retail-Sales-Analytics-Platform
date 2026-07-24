#!/usr/bin/env python
# coding: utf-8

# ## GoldLayerNotebook
# 
# null

# In[ ]:


import uuid
from datetime import datetime
from pyspark.sql.functions import col, lit, current_timestamp, sum as _sum, countDistinct, expr

# Pipeline Variables & Setup
pipeline_name = "gold_daily_sales"
run_id = str(uuid.uuid4())
start_time = datetime.now()

spark.sql("CREATE SCHEMA IF NOT EXISTS RetailSalesLakehouse.gold")

spark.sql("""
    CREATE TABLE IF NOT EXISTS RetailSalesLakehouse.gold.gold_daily_sales (
        sales_date DATE,
        region STRING,
        category STRING,
        total_orders BIGINT,
        total_quantity_sold BIGINT,
        total_revenue_usd DOUBLE,
        _created_at TIMESTAMP
    ) USING DELTA
""")

# Check Watermark with Fallback for Initial Load
watermark_df = spark.table("RetailSalesLakehouse.silver.watermark") \
    .filter(col("table_name") == "orders") \
    .select("last_loaded_value", "watermark_column")

watermark_rows = watermark_df.collect()

# Fallback: If no watermark exists or table is empty, start from beginning of time
if len(watermark_rows) > 0 and watermark_rows[0]["last_loaded_value"] is not None:
    last_loaded_value = watermark_rows[0]["last_loaded_value"]
    watermark_col_name = watermark_rows[0]["watermark_column"]
else:
    last_loaded_value = "1970-01-01 00:00:00"
    watermark_col_name = "order_date"

# Check if Gold Table is empty (full load on first run regardless of watermark)
gold_record_count = spark.table("RetailSalesLakehouse.gold.gold_daily_sales").count()
is_initial_load = (gold_record_count == 0)

if is_initial_load:
    print(f"Initial Run Detected (Gold table is empty). Bypassing watermark to process ALL Silver data.")
    effective_watermark = "1970-01-01 00:00:00"
else:
    print(f" Incremental Run. Processing Silver orders where order_date > '{last_loaded_value}'")
    effective_watermark = last_loaded_value

# Create Initial Audit Entry
initial_audit_df = spark.createDataFrame([(
    run_id, pipeline_name, "FULL" if is_initial_load else "INCREMENTAL",
    start_time, None, 0, 0, 0, watermark_col_name, last_loaded_value, "STARTED", None
)], schema="""
    run_id STRING, table_name STRING, load_type STRING, 
    start_time TIMESTAMP, end_time TIMESTAMP, 
    records_read LONG, records_inserted LONG, records_updated LONG, 
    watermark_column STRING, watermark_value TIMESTAMP, 
    status STRING, error_message STRING
""")

initial_audit_df.write.format("delta").mode("append").saveAsTable("RetailSalesLakehouse.silver.audit_log")

try:
    # Read Silver Orders
    inc_orders_df = spark.table("RetailSalesLakehouse.silver.silver_orders") \
        .filter(col("order_date") > effective_watermark)
    
    records_read_count = inc_orders_df.count()
    print(f"Orders Read for Processing: {records_read_count}")

    if records_read_count == 0:
        print("No new/updated records found in Silver. Exiting gracefully.")
        end_time = datetime.now()
        spark.sql(f"""
            UPDATE RetailSalesLakehouse.silver.audit_log 
            SET status = 'SUCCESS', end_time = TIMESTAMP'{end_time}' 
            WHERE run_id = '{run_id}'
        """)
    else:
        # Get latest watermark value from current batch
        new_max_watermark = inc_orders_df.select(expr("MAX(order_date)")).collect()[0][0]
        inc_orders_df.createOrReplaceTempView("inc_silver_orders")

        # Execute SQL MERGE INTO
        merge_query = """
        MERGE INTO RetailSalesLakehouse.gold.gold_daily_sales AS target
        USING (
            WITH order_details AS (
                SELECT 
                    o.order_id,
                    CAST(o.order_date AS DATE) AS sales_date,
                    o.region,
                    o.currency,
                    p.category,
                    i.quantity,
                    i.unit_price
                FROM inc_silver_orders o
                INNER JOIN RetailSalesLakehouse.silver.silver_order_items i ON o.order_id = i.order_id
                INNER JOIN RetailSalesLakehouse.silver.silver_products p ON i.product_id = p.product_id
            ),
            orders_with_rates AS (
                SELECT 
                    d.sales_date,
                    d.region,
                    d.category,
                    d.order_id,
                    d.quantity,
                    d.unit_price,
                    CASE 
                        WHEN d.currency = 'USD' THEN 1.0 
                        ELSE COALESCE(r.to_usd_rate, 1.0) 
                    END AS effective_rate
                FROM order_details d
                LEFT JOIN RetailSalesLakehouse.silver.silver_exchangerate r
                    ON d.sales_date = r.rate_date AND d.currency = r.currency
            )
            SELECT 
                sales_date,
                region,
                category,
                COUNT(DISTINCT order_id) AS total_orders,
                SUM(quantity) AS total_quantity_sold,
                SUM(quantity * unit_price * effective_rate) AS total_revenue_usd,
                CURRENT_TIMESTAMP() AS _created_at
            FROM orders_with_rates
            GROUP BY sales_date, region, category
        ) AS source
        ON  target.sales_date = source.sales_date
        AND target.region = source.region
        AND target.category = source.category

        WHEN MATCHED THEN
          UPDATE SET 
            target.total_orders = source.total_orders,
            target.total_quantity_sold = source.total_quantity_sold,
            target.total_revenue_usd = source.total_revenue_usd,
            target._created_at = source._created_at

        WHEN NOT MATCHED THEN
          INSERT (sales_date, region, category, total_orders, total_quantity_sold, total_revenue_usd, _created_at)
          VALUES (source.sales_date, source.region, source.category, source.total_orders, source.total_quantity_sold, source.total_revenue_usd, source._created_at)
        """
        
        spark.sql(merge_query)

        # Get merge operation row counts
        history_df = spark.sql("DESCRIBE HISTORY RetailSalesLakehouse.gold.gold_daily_sales")
        metrics = history_df.select("operationMetrics").first()["operationMetrics"]

        records_inserted = int(metrics.get("numTargetRowsInserted", 0))
        records_updated = int(metrics.get("numTargetRowsUpdated", 0))

        # Update Watermark Table
        spark.sql(f"""
            UPDATE RetailSalesLakehouse.silver.watermark
            SET last_loaded_value = TIMESTAMP'{new_max_watermark}',
                updated_time = CURRENT_TIMESTAMP()
            WHERE table_name = 'orders'
        """)
        print(f" Watermark updated to {new_max_watermark}")

        #  Audit Log Entry
        end_time = datetime.now()
        spark.sql(f"""
            UPDATE RetailSalesLakehouse.silver.audit_log
            SET status = 'SUCCESS',
                end_time = TIMESTAMP'{end_time}',
                records_read = {records_read_count},
                records_inserted = {records_inserted},
                records_updated = {records_updated},
                watermark_value = TIMESTAMP'{new_max_watermark}'
            WHERE run_id = '{run_id}'
        """)
        print(f" Gold layer build complete!")

except Exception as e:
    error_str = str(e).replace("'", "''")[:500]
    end_time = datetime.now()
    spark.sql(f"""
        UPDATE RetailSalesLakehouse.silver.audit_log
        SET status = 'FAILED',
            end_time = TIMESTAMP'{end_time}',
            error_message = '{error_str}'
        WHERE run_id = '{run_id}'
    """)
    raise e

