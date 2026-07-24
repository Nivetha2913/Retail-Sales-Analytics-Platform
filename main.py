from fastapi import FastAPI, HTTPException
from fastapi.concurrency import run_in_threadpool
from pydantic import BaseModel
from typing import Optional, List
from datetime import date
import pyodbc

app = FastAPI(title="Retail Sales Gold API")

class DailyRevenueResponse(BaseModel):
    sales_date: date
    region: str
    category: str
    total_orders: int
    total_quantity_sold: int
    total_revenue_usd: float

#Fabric Configuration

FABRIC_SQL_ENDPOINT = "ohk6lkhiim6ezfv6gravnt3iq4.datawarehouse.fabric.microsoft.com"
DATABASE = "RetailSalesLakehouse"

# Database Connection
def get_connection():
    conn_str = (
        f"Driver={{ODBC Driver 17 for SQL Server}};"
        f"Server={FABRIC_SQL_ENDPOINT},1433;"
        f"Database={DATABASE};"
        "Authentication=ActiveDirectoryInteractive;"
        "Encrypt=yes;"
        "TrustServerCertificate=no;"
    )

    return pyodbc.connect(conn_str)

# Revenue Query

def query_fabric(region, category, start_date, end_date):

    conn = get_connection()
    cursor = conn.cursor()

    query = """
        SELECT
            sales_date,
            region,
            category,
            total_orders,
            total_quantity_sold,
            total_revenue_usd
        FROM gold.gold_daily_sales
        WHERE 1 = 1
    """

    params = []

    if region:
        query += " AND UPPER(region)=?"
        params.append(region.upper().strip())

    if category:
        query += " AND UPPER(category)=?"
        params.append(category.upper().strip())

    if start_date:
        query += " AND sales_date>=?"
        params.append(start_date)

    if end_date:
        query += " AND sales_date<=?"
        params.append(end_date)

    cursor.execute(query, params)

    rows = cursor.fetchall()

    results = [
        {
            "sales_date": row[0],
            "region": row[1],
            "category": row[2],
            "total_orders": row[3],
            "total_quantity_sold": row[4],
            "total_revenue_usd": float(row[5]),
        }
        for row in rows
    ]

    conn.close()

    return results


# Generic SQL Executor
def execute_sql(sql):

    conn = get_connection()

    cursor = conn.cursor()

    cursor.execute(sql)

    columns = [column[0] for column in cursor.description]

    rows = cursor.fetchall()

    results = [
        dict(zip(columns, row))
        for row in rows
    ]

    conn.close()

    return results


# Existing Revenue Endpoint
@app.get("/revenue", response_model=List[DailyRevenueResponse])
async def get_daily_revenue(
    region: Optional[str] = None,
    category: Optional[str] = None,
    start_date: Optional[date] = None,
    end_date: Optional[date] = None
):

    if start_date and end_date and start_date > end_date:
        raise HTTPException(
            status_code=400,
            detail="Invalid date range."
        )

    try:
        return await run_in_threadpool(
            query_fabric,
            region,
            category,
            start_date,
            end_date,
        )

    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Database Query Error: {str(e)}"
        )


# Optional GenAI Ask Endpoint

@app.get("/ask")
async def ask(question: str):

    question = question.lower().strip()

    if "best region" in question:

        sql = """
        SELECT TOP 1
            region,
            SUM(total_revenue_usd) AS total_revenue
        FROM gold.gold_daily_sales
        GROUP BY region
        ORDER BY total_revenue DESC;
        """

    elif "top region" in question:

        sql = """
        SELECT TOP 1
            region,
            SUM(total_revenue_usd) AS total_revenue
        FROM gold.gold_daily_sales
        GROUP BY region
        ORDER BY total_revenue DESC;
        """

    elif "top category" in question:

        sql = """
        SELECT TOP 1
            category,
            SUM(total_revenue_usd) AS total_revenue
        FROM gold.gold_daily_sales
        GROUP BY category
        ORDER BY total_revenue DESC;
        """

    elif "best category" in question:

        sql = """
        SELECT TOP 1
            category,
            SUM(total_revenue_usd) AS total_revenue
        FROM gold.gold_daily_sales
        GROUP BY category
        ORDER BY total_revenue DESC;
        """

    elif "total revenue" in question:

        sql = """
        SELECT
            SUM(total_revenue_usd) AS total_revenue
        FROM gold.gold_daily_sales;
        """

    elif "total orders" in question:

        sql = """
        SELECT
            SUM(total_orders) AS total_orders
        FROM gold.gold_daily_sales;
        """

    else:

        return {
            "question": question,
            "message": "Question not supported yet.",
            "supported_questions": [
                "What is the best region?",
                "What is the top category?",
                "What is the total revenue?",
                "What are the total orders?"
            ]
        }

    try:

        result = await run_in_threadpool(
            execute_sql,
            sql
        )

        return {
            "question": question,
            "generated_sql": sql,
            "result": result
        }

    except Exception as e:

        raise HTTPException(
            status_code=500,
            detail=f"Database Query Error: {str(e)}"
        )