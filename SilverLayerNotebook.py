#!/usr/bin/env python
# coding: utf-8

# ## SilverLayerNotebook
# 
# null

# ## Create Audit Log Table

# In[72]:


# The command is not a standard IPython magic command. It is designed for use within Fabric notebooks only.
# %%sql
# CREATE TABLE IF NOT EXISTS silver.audit_log
# (
#     run_id STRING,
#     table_name STRING,
#     load_type STRING,
#     start_time TIMESTAMP,
#     end_time TIMESTAMP,
#     records_read BIGINT,
#     records_inserted BIGINT,
#     records_updated BIGINT,
#     watermark_column STRING,
#     watermark_value TIMESTAMP,
#     status STRING,
#     error_message STRING
# )
# USING DELTA;


# ## Create Watermark Table

# In[73]:


# The command is not a standard IPython magic command. It is designed for use within Fabric notebooks only.
# %%sql
# CREATE TABLE IF NOT EXISTS silver.watermark
# (
#     table_name STRING,
#     watermark_column STRING,
#     last_loaded_value TIMESTAMP,
#     updated_time TIMESTAMP
# )
# USING DELTA;


# In[74]:


from pyspark.sql.functions import *
from pyspark.sql.window import Window
from delta.tables import DeltaTable

from datetime import datetime
import uuid


# #### Get Previous Watermark

# In[75]:


def get_last_watermark(table_name):

    df = (spark.table("silver.watermark").filter(col("table_name") == table_name))

    if df.count() == 0:
        return None

    return (
        df.select("last_loaded_value")
        .collect()[0][0]
    )


# #### Update Watermark

# In[76]:


from datetime import datetime
from pyspark.sql.types import *

def update_watermark(
    table_name,
    watermark_column,
    value
):

    if value is None:
        return


    # Convert date to timestamp
    if not isinstance(value, datetime):
        value = datetime.combine(
            value,
            datetime.min.time()
        )

    data = [(table_name, watermark_column,value, datetime.now())]

    schema = StructType([StructField("table_name",StringType(),False),
                    StructField("watermark_column",StringType(),False),
                    StructField("last_loaded_value",TimestampType(),True),
                    StructField("updated_time",TimestampType(),True)])

    df = spark.createDataFrame(data,schema)

    df.createOrReplaceTempView("new_watermark")

    spark.sql("""

    MERGE INTO silver.watermark target
    USING new_watermark source
    ON target.table_name = source.table_name
    WHEN MATCHED THEN UPDATE SET
    target.watermark_column = source.watermark_column,
    target.last_loaded_value = source.last_loaded_value,
    target.updated_time = source.updated_time
    WHEN NOT MATCHED THEN INSERT *
    """)


# #### Write Audit Log

# In[77]:


from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    TimestampType,
    LongType
)


def write_audit(
    run_id,
    table_name,
    load_type,
    start_time,
    end_time,
    records_read,
    inserted,
    updated,
    watermark_column,
    watermark_value,
    status,
    error=None
):

    # Audit Table Schema
    audit_schema = StructType([
        StructField("run_id", StringType(), True),
        StructField("table_name", StringType(), True),
        StructField("load_type", StringType(), True),

        StructField("start_time", TimestampType(), True),
        StructField("end_time", TimestampType(), True),

        StructField("records_read", LongType(), True),
        StructField("records_inserted", LongType(), True),
        StructField("records_updated", LongType(), True),

        StructField("watermark_column", StringType(), True),
        StructField("watermark_value", TimestampType(), True),

        StructField("status", StringType(), True),
        StructField("error_message", StringType(), True)
    ])


    # Audit Record
    audit_data = [
        (
            run_id,
            table_name,
            load_type,
            start_time,
            end_time,
            records_read,
            inserted,
            updated,
            watermark_column,
            watermark_value,
            status,
            error
        )
    ]


    # Create Audit DataFrame
    audit_df = spark.createDataFrame(
        audit_data,
        schema=audit_schema
    )


    # Write Audit Log
    (
        audit_df
        .write
        .format("delta")
        .mode("append")
        .saveAsTable("silver.audit_log")
    )


# In[ ]:


#Merge Condition
def merge_delta(df,target_path,merge_condition):

    if not DeltaTable.isDeltaTable(spark,target_path):


        df.write.format("delta").mode("overwrite").option("mergeSchema","true").save(target_path)

    else:

        delta_table = DeltaTable.forPath(spark,target_path)
        (
        delta_table.alias("target").merge(df.alias("source"),merge_condition)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
        )


# ## Orders

# In[80]:


def process_orders():
    run_id = str(uuid.uuid4())
    table_name = "orders"
    watermark_column = "order_date"
    target_path = "Tables/silver/silver_orders"
    start_time = datetime.now()
    try:
        # Watermark
        last_watermark = get_last_watermark(table_name)

        load_type = ("FULL" if last_watermark is None else "INCREMENTAL")

        print("Processing Orders")

        df = spark.table("bronze.bronze_raworders")

        # Incremental Filter
        if last_watermark is not None:
            df = df.filter(to_timestamp(col(watermark_column)) > last_watermark)
        records_read = df.count()

        print("Records Read:",records_read)
        clean_date = coalesce(to_date(substring(trim(col("order_date")), 1, 10), "yyyy-MM-dd"),
                            to_date(trim(col("order_date")),"MM/dd/yyyy"),to_date(trim(col("order_date")),"dd/MM/yyyy"))

        # Remove duplicates
        window_spec = ( Window.partitionBy("order_id").orderBy(col("order_date").desc()))

        silver_df = (df.withColumn("order_date",clean_date)
                        .withColumn("customer_id",when(col("customer_id").isNull()|(trim(col("customer_id"))==""),"UNKNOWN").otherwise(trim(col("customer_id"))))
                        .withColumn("currency",upper(trim(col("currency"))))
                        .withColumn("row_number",row_number()
                .over(window_spec)
                )
            .filter(col("row_number")==1)
            .drop( "row_number")
            .withColumn( "_processed_time", current_timestamp()
            )
        )

        # MERGE
        merge_delta(silver_df,target_path,
            """
            target.order_id = source.order_id

            """
        )

        inserted_count = records_read
        updated_count = 0

        # Watermark
        new_watermark = (silver_df.select(max(to_timestamp(col("order_date")))).collect()[0][0])
        update_watermark(table_name,watermark_column,new_watermark)

        # Audit
        write_audit(
            run_id,
            table_name,
            load_type,
            start_time,
            datetime.now(),
            records_read,
            inserted_count,
            updated_count,
            watermark_column,
            new_watermark,
            "SUCCESS"
        )

        print( "Orders completed")

    except Exception as e:
        write_audit(
            run_id,
            table_name,
            load_type,
            start_time,
            datetime.now(),
            0,
            0,
            0,
            watermark_column,
            None,
            "FAILED",
            str(e)
        )
        raise e


# ## Order_items

# In[81]:


def process_order_items():
    run_id = str(uuid.uuid4())
    table_name = "order_items"
    watermark_column =  None
    target_path = "Tables/silver/silver_order_items"
    start_time=datetime.now()

    try:
        print("Processing Order Items")

        df = spark.table("bronze.bronze_raworderitems")
        records_read=df.count()

        print("Records Read:",records_read)
        silver_df=(df.withColumn("order_item_id", col("order_item_id").cast("long"))
                    .withColumn("order_id", col("order_id").cast("long"))
                    .withColumn("quantity", col("quantity").cast("integer"))
                    .withColumn("unit_price", col("unit_price").cast("double"))
                    .filter(col("quantity") > 0)
                    .filter(col("unit_price") >= 0)
                    .dropDuplicates(["order_item_id"])
                    .withColumn("_processed_time",current_timestamp()))

        # Merge
        merge_delta(silver_df,target_path,

            """
            target.order_item_id = source.order_item_id

            """
             )
        
        inserted = records_read
        updated = 0

        write_audit(
            run_id,
            table_name,
            "Full",
            start_time,
            datetime.now(),
            records_read,
            inserted,
            updated,
            watermark_column,
            None,
            "SUCCESS"
        )

        print("Order Items completed")

    except Exception as e:
        write_audit(
            run_id,
            table_name,
            "FULL",
            start_time,
            datetime.now(),
            0,
            0,
            0,
            watermark_column,
            None,
            "FAILED",
            str(e)
        )
        raise e


# ## Products

# In[82]:


def process_products():
    run_id = str(uuid.uuid4())
    table_name = "products"
    watermark_column = None
    target_path = "Tables/silver/silver_products"
    start_time = datetime.now()

    try:
        print("Processing Products")

        df = spark.table("bronze.bronze_rawproducts")

        records_read = df.count()

        print("Records Read:",records_read)
        silver_df=(df.withColumn("product_id", trim(col("product_id")))
                    .withColumn("category", upper(trim(col("category"))))
                    .withColumn("supplier_id",when(col("supplier_id").isNull()|(trim(col("supplier_id")) == ""),"UNKNOWN")
                    .otherwise(trim(col("supplier_id"))))
                    .dropDuplicates(["product_id"])
                    .withColumn("_processed_time", current_timestamp()))

        merge_delta(silver_df, target_path,
                """
                target.product_id = source.product_id

                """
            )

        inserted = records_read
        updated = 0
        

        write_audit(
            run_id,
            table_name,
            'FULL',
            start_time,
            datetime.now(),
            records_read,
            inserted,
            updated,
            watermark_column,
            None,
            "SUCCESS"
        )

        print("Products completed")

    except Exception as e:

        write_audit(
            run_id,
            table_name,
            "FULL",
            start_time,
            datetime.now(),
            0,
            0,
            0,
            watermark_column,
            None,
            "FAILED",
            str(e)
        )
        raise e


# ## Customers

# In[87]:


def process_customers():
    run_id=str(uuid.uuid4())
    table_name="customers"
    watermark_column="signup_date"
    target_path="Tables/silver/silver_customers"
    start_time=datetime.now()

    try:
        last_watermark=get_last_watermark(table_name)

        load_type = ("FULL" if last_watermark is None else "INCREMENTAL")

        df=spark.table("bronze.bronze_rawcustomers")

        if last_watermark:
            df=df.filter(col("signup_date") > last_watermark)

        records_read=df.count()
        print("Records Read:",records_read)

        window_spec=(Window.partitionBy("customer_id").orderBy(col(watermark_column).desc()))

        silver_df=(df.withColumn("customer_id",trim(col("customer_id")))
                    .withColumn("email",lower(trim(col("email"))))
                    .withColumn("country",upper(trim(col("country"))))
                    .withColumn("row_num",row_number().over(window_spec))
                    .filter(col("row_num")==1)
                    .drop("row_num")
                    .withColumn("_processed_time",current_timestamp()))

        merge_delta(silver_df, target_path,

            """
            target.customer_id = source.customer_id

            """
        )

        inserted = records_read
        updated = 0
        new_watermark = (silver_df.select(max(to_timestamp(col("signup_date")))).collect()[0][0])
        update_watermark(table_name,watermark_column,new_watermark)

        write_audit(
            run_id,
            table_name,
            load_type,
            start_time,
            datetime.now(),
            records_read,
            inserted,
            updated,
            watermark_column,
            new_watermark,
            "SUCCESS"
        )

        print("Customers completed")

    except Exception as e:

        write_audit(
            run_id,
            table_name,
            load_type,
            start_time,
            datetime.now(),
            0,
            0,
            0,
            watermark_column,
            None,
            "FAILED",
            str(e)
        )
        raise e


# ## Exchange_rates

# In[88]:


def process_exchange_rates():
    run_id=str(uuid.uuid4())
    table_name="exchangerate"
    watermark_column="date"
    target_path="Tables/silver/silver_exchangerate"
    start_time=datetime.now()

    try:
        last_watermark=get_last_watermark(table_name)
        load_type = ("FULL" if last_watermark is None else "INCREMENTAL")
        df=spark.table("bronze.bronze_exchangerate")
        if last_watermark is not None:
            df = df.filter(col("date")>last_watermark)
        records_read = df.count()

        print("Records Read:",records_read)

        silver_df=(df.withColumn("currency", upper(trim(col("currency"))))
                    .withColumn("rate_date", to_date(col("date")))
                    .withColumn("to_usd_rate", col("to_usd_rate").cast("double"))
                    .withColumn("_processed_time", current_timestamp()))

        merge_delta(silver_df, target_path,
            """
            target.currency = source.currency
            AND
            target.rate_date = source.rate_date
            """
        )

        inserted = records_read
        updated = 0
        new_watermark = (silver_df.select(max(to_timestamp(col("rate_date")))).collect()[0][0])
        update_watermark(table_name,watermark_column,new_watermark)

        write_audit(
            run_id,
            table_name,
            "FULL",
            start_time,
            datetime.now(),
            records_read,
            inserted,
            updated,
            watermark_column,
            new_watermark,
            "SUCCESS"
        )


        print("Exchange Rates completed")

    except Exception as e:

        write_audit(
            run_id,
            table_name,
            "FAILED",
            start_time,
            datetime.now(),
            0,
            0,
            0,
            watermark_column,
            None,
            "FAILED",
            str(e)
        )
        raise e


# ## Execute Functions

# In[89]:


process_orders()
process_order_items()
process_products()
process_customers()
process_exchange_rates()

print("All Silver Layer Transformations Completed Successfully")

