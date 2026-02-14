<<<<<<< HEAD
# Retail Sales Analytics - PySpark ETL Pipeline

## Project Overview
This project demonstrates a complete PySpark ETL pipeline for retail sales analytics using the Bronze-Silver-Gold data lakehouse architecture. The pipeline processes sales data from a retail chain with 50 stores, performing data cleaning, transformations, and advanced analytics using PySpark DataFrames, SQL, and window functions.

## Architecture - Bronze-Silver-Gold Layers

### Bronze Layer (Raw Data)
The Bronze layer stores raw data exactly as received from source systems with minimal processing.

**Purpose:**
- Preserve original data for audit and replay
- Enable data lineage tracking
- Support schema evolution

**Implementation:**
- Read CSV files with schema inference
- Store as Parquet format for efficient storage
- No data quality filters applied

**Data Sources:**
- `sales.csv` - Transaction records (FACT table - large volume)
- `products.csv` - Product catalog (DIM table - small)
- `stores.csv` - Store information (DIM table - small)

**Key Features:**
- Header detection enabled
- Automatic schema inference
- Data quality issue identification (nulls, invalid values)

### Silver Layer (Cleaned & Enriched Data)
The Silver layer contains cleaned, validated, and enriched data ready for analytics.

**Purpose:**
- Remove invalid and duplicate records
- Standardize data types
- Apply business rules
- Enrich data through joins

**Data Cleaning Steps:**
1. **Remove Invalid Rows**
   - Drop records with missing product_id, store_id, or sale_id
   - Remove duplicate sale_id records

2. **Fix Data Types**
   - Convert quantity to integer
   - Convert price to integer
   - Convert sale_timestamp to timestamp format

3. **Apply Business Rules**
   - Filter out negative or zero quantity
   - Filter out zero or negative prices
   - Remove returned transactions

4. **Create Calculated Columns**
   - `total_amount` = quantity × price
   - `sale_date` extracted from sale_timestamp

5. **Data Enrichment via Broadcast Joins**
   - Join sales with products (add product_name, category, brand)
   - Join with stores (add store_name, city, state)
   - Use broadcast joins for dimension tables to optimize performance

**Storage Format:** Parquet

### Gold Layer (Business-Level Aggregates)
The Gold layer contains aggregated, analytics-ready datasets optimized for specific business use cases.

**Purpose:**
- Provide pre-computed KPIs
- Enable fast dashboard queries
- Support advanced analytics

**Key Business Metrics:**

1. **Daily Store Revenue**
   - Aggregates revenue by date, store, city, and state
   - Partitioned by sale_date for query optimization
   - Format: Delta Lake

2. **Daily Product Rankings**
   - Ranks products by revenue within each day
   - Uses window functions with partitionBy sale_date
   - Shows top-performing products daily

3. **Store Running Revenue**
   - Calculates cumulative revenue per store over time
   - Uses unbounded preceding window frame
   - Tracks growth trends for each store

**Storage Format:** Delta Lake with partitioning

## Technical Implementation

### Step 1: Bronze Layer - Raw Data Ingestion
```python
# Load raw CSV files with schema inference
sales_bronze_df = spark.read.option("header", "true").option("inferSchema", "true").csv("sales.csv")
products_bronze_df = spark.read.option("header", "true").option("inferSchema", "true").csv("products.csv")
stores_bronze_df = spark.read.option("header", "true").option("inferSchema", "true").csv("stores.csv")
```

**Data Quality Checks:**
- Null value detection across all columns
- Invalid value identification (negative quantities, zero prices)
- Duplicate record counts

### Step 2: Silver Layer - Data Cleaning & Transformation
```python
# Remove invalid rows and duplicates
sales_silver_df = sales_bronze_df.dropna(subset=["sale_id", "product_id", "store_id"]).dropDuplicates(["sale_id"])

# Fix data types
sales_silver_df = sales_silver_df.withColumn("quantity", col("quantity").cast("int"))
                                 .withColumn("price", col("price").cast("int"))
                                 .withColumn("sale_time", to_timestamp("sale_timestamp"))

# Apply business rules
sales_silver_df = sales_silver_df.filter((col("quantity") > 0) & (col("price") > 0))
                                 .filter(col("is_returned") == False)

# Create calculated columns
sales_silver_df = sales_silver_df.withColumn("total_amount", col("quantity") * col("price"))
                                 .withColumn("sale_date", to_date("sale_timestamp"))
```

### Step 3: Broadcast Join Optimization
Broadcast joins are used to optimize joins between large fact tables and small dimension tables.

**Implementation:**
```python
from pyspark.sql.functions import broadcast

sales_enriched_df = (sales_silver_df
    .join(broadcast(products_silver_df), "product_id", "left")
    .join(broadcast(stores_silver_df), "store_id", "left"))
```

**Actual Performance Results (135,301 rows, 1.85 MB data):**

| Metric | Normal Join (SortMergeJoin) | Broadcast Join (BroadcastHashJoin) |
|--------|----------------------------|-----------------------------------|
| Wall-clock Time | ~283 ms | ~465 ms |
| Shuffle | Small | Zero |
| Join Type | SortMergeJoin | BroadcastHashJoin |
| Winner | Normal Join | - |

**Key Insight:**
On small datasets, broadcast join was SLOWER than normal join. This is because:
- Data already fits in memory (only 1.85 MB)
- Broadcast overhead (serialization, distribution, hash table building) exceeds shuffle cost
- Small shuffle operations are cheap in Spark

**When Broadcast Joins WIN:**
Broadcast joins provide 3-5x performance improvements when:
- Fact table has millions/billions of rows
- Shuffle would move hundreds of MB or GB
- Network I/O becomes the bottleneck
- Production-scale data (TB range)

**Understanding:**
"Broadcast joins eliminate shuffle, but on small datasets the broadcast overhead can outweigh the benefit, making normal joins faster."

For detailed performance analysis, see [Broadcast_Join_Analysis.md](Broadcast_Join_Analysis.md)

### Step 4: Window Functions for Advanced Analytics

**Product Daily Ranking:**
```python
product_rank_window = Window.partitionBy("sale_date").orderBy(col("daily_product_revenue").desc())
daily_product_rank_df = daily_product_revenue_df.withColumn("daily_rank", rank().over(product_rank_window))
```

**Running Revenue Calculation:**
```python
store_running_window = Window.partitionBy("store_id").orderBy("sale_date")
                             .rowsBetween(Window.unboundedPreceding, Window.currentRow)
store_running_revenue_df = daily_store_revenue_df.withColumn("running_revenue", 
                                                             sum("daily_revenue").over(store_running_window))
```

### Step 5: Gold Layer - Optimized Outputs
```python
# Write partitioned Delta tables
daily_store_revenue_df.write.format("delta").mode("overwrite")
    .partitionBy("sale_date").save("gold/daily_store_revenue")

daily_product_rank_df.write.format("delta").mode("overwrite")
    .partitionBy("sale_date").save("gold/daily_product_rank")

store_running_revenue_df.write.format("delta").mode("overwrite")
    .save("gold/store_running_revenue")
```

## PySpark Concepts Covered

### 1. Spark Architecture
- **Driver:** Coordinates job execution and maintains cluster state
- **Executors:** Run tasks and store data in memory
- **Jobs:** Created for each action (count, write, show)
- **Stages:** Divided at shuffle boundaries
- **Tasks:** Parallel units of work processing partitions

### 2. DataFrame Operations
- **Transformations (lazy):** filter, select, withColumn, join
- **Actions (eager):** count, show, write, collect

### 3. Data Quality & Validation
- Null checks using isNull()
- Business rule validation
- Row count verification after joins
- Schema validation with printSchema()

### 4. Join Strategies
- **Broadcast Join:** For small dimension tables (<10MB)
- **Sort-Merge Join:** For large-large table joins
- Shuffle behavior analysis in Spark UI

### 5. Window Functions
- **rank():** Assigns ranks with gaps for ties
- **row_number():** Sequential numbering
- **sum() with window:** Running totals
- **partitionBy:** Groups data for windowing
- **orderBy:** Defines window ordering
- **rowsBetween:** Defines window frame boundaries

### 6. Performance Optimization
- Partition pruning with partitionBy columns
- Broadcast joins for dimension tables
- Delta Lake for ACID transactions
- Parquet columnar format for compression

### 7. Spark UI Analysis
Key metrics monitored:
- Job duration and stage count
- Shuffle read/write volumes
- Task execution time distribution
- Skew detection in data partitions
- DAG visualization for query plans

## File Structure
```
Sales Analytics-9/
├── Bronze.ipynb          # Raw data ingestion and quality checks
├── Silver.ipynb          # Data cleaning, transformation, and joins
├── Gold.ipynb            # Aggregations and window functions
├── README.md             # This documentation
├── sales.csv             # Raw sales transactions
├── products.csv          # Product catalog
└── stores.csv            # Store information
```

## Data Validation Results

### Bronze Layer Validation
- Schema inspection completed for all tables
- Null values identified and documented
- Invalid values detected (negative quantities, zero prices)

### Silver Layer Validation
- Zero invalid quantity/price records after filtering
- Zero duplicate sale_id records after deduplication
- Row count matches after joins (no unexpected row explosion)
- All dates properly converted to date/timestamp types

### Gold Layer Validation
- No negative revenue values in aggregations
- No invalid ranks (all ranks >= 1)
- Running totals monotonically increasing per store
- Partition files created successfully

## Key Learnings

1. **Bronze-Silver-Gold Pattern Benefits:**
   - Clear separation of concerns
   - Enables data replay from any layer
   - Supports multiple consumer use cases
   - Maintains data lineage

2. **Broadcast Join Optimization:**
   - Critical for dimension table joins on LARGE datasets
   - Eliminates shuffle operations
   - Best for dimension tables under 10MB with large fact tables
   - On small datasets, normal joins may be faster due to broadcast overhead
   - Always test with production-scale data before optimizing

3. **Window Functions:**
   - Enable complex analytics without self-joins
   - Partition data for grouped calculations
   - Support running totals and rankings
   - Crucial for time-series analysis

4. **Delta Lake Advantages:**
   - ACID transaction support
   - Time travel capabilities
   - Schema enforcement and evolution
   - Optimized reads with statistics

5. **Data Quality:**
   - Early validation prevents downstream errors
   - Document assumptions and business rules
   - Always verify row counts after joins
   - Monitor for data skew

## Spark UI Insights
When analyzing performance in Spark UI:
- Check Stages for shuffle operations
- Identify skewed tasks with long execution times
- Verify broadcast joins show "BroadcastHashJoin" in explain plan
- Monitor shuffle read/write bytes
- Use DAG visualization to understand query execution flow

## Conclusion
This project demonstrates a production-ready PySpark ETL pipeline with proper data layering, performance optimizations, and comprehensive data quality checks. The Bronze-Silver-Gold architecture provides a scalable foundation for enterprise data analytics workloads.
=======
# meshram.sagar
Capstone projects for meshram.sagar@neuleap.ai
>>>>>>> 2b23257f6a11240daa030424dc036f3ddcf7e20a
