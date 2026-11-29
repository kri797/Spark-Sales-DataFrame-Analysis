# Assignment 2: Sales Data Processing and Business Intelligence Using Spark DataFrames

A PySpark application that analyses retail sales transactions from multiple stores to measure sales performance, identify profitable products and compare regional performance. It also compares RDDs with DataFrames and examines Spark's execution plan, DAG and lazy evaluation.

## Project Structure
```
├── sales_data.csv       # Dataset (300 transactions)
├── gen_data.py          # Script used to generate the dataset
├── sales_analysis.py    # Complete PySpark implementation
├── screenshots/         # Spark UI and DAG screenshots
└── README.md
```

## Dataset
`sales_data.csv` has 300 transactions from 6 store locations (Delhi, Mumbai, Bengaluru, Chennai, Kolkata, Faridabad) across 4 categories. A few missing and invalid values were deliberately included to demonstrate data-quality checks.

| Column | Description |
|---|---|
| TransactionID | Unique transaction identifier |
| ProductName | Product sold |
| Category | Electronics, Groceries, Clothing, Home & Kitchen |
| StoreLocation | Store city |
| QuantitySold | Units sold |
| UnitPrice | Price per unit (Rs.) |
| TransactionDate | Date of transaction |

## Tasks Implemented
| # | Task | Approach |
|---|---|---|
| 2 | Create DataFrame from CSV | `spark.read.csv(..., header=True, inferSchema=True)` |
| 3a | Schema and structure | `printSchema()`, `count()`, `show()` |
| 3b | Missing / invalid values | Null counts per column; filter for quantity or price <= 0. Found 3 rows with nulls and 2 with invalid values; 295 of 300 records remain after cleaning |
| 3c | Total sales per transaction | `TotalSales = QuantitySold * UnitPrice` |
| 3d | Revenue by category | `groupBy("Category").sum(TotalSales)` |
| 3e | Top 5 best-selling products | Group by product, sum quantity, sort descending, `limit(5)` |
| 3f | Location-wise revenue | `groupBy("StoreLocation")` |
| 3g | Transactions above Rs.10,000 | `filter(TotalSales > 10000)` (104 transactions) |
| 4 | Grouping, aggregation, sorting, filtering | Category x Location summary and monthly revenue |
| 5 | RDD vs DataFrame | Same job (revenue per category) implemented both ways and timed |
| 6 | Execution plan and DAG | `explain(True)` and the Spark UI |
| 7 | Lazy evaluation and optimization | Transformations vs action timing demo |

## Key Results

**Revenue by category**

| Category | Revenue (Rs.) |
|---|---|
| Electronics | 36,81,000 |
| Clothing | 7,36,800 |
| Home & Kitchen | 5,41,150 |
| Groceries | 1,84,400 |

**Location-wise revenue**

| Location | Revenue (Rs.) |
|---|---|
| Kolkata | 11,24,300 |
| Mumbai | 11,17,950 |
| Faridabad | 11,06,350 |
| Delhi | 7,79,250 |
| Chennai | 6,07,600 |
| Bengaluru | 4,07,900 |

**Top 5 best-selling products (by quantity)**: Kurta (130), Sugar 5kg (125), Water Bottle (109), Jeans (108), Jacket (104).

Electronics dominates revenue even though it sells fewer units, because of its high unit prices. The best-selling products by volume are low-priced items.

## RDD vs DataFrame Comparison
Both implementations compute revenue per category and produce identical results.

| Aspect | RDD | DataFrame |
|---|---|---|
| Data representation | Unstructured records (strings/tuples), no schema | Rows with named columns and a schema |
| Optimization | None; runs the lambda functions exactly as written | Catalyst optimizer (predicate pushdown, column pruning) and Tungsten code generation |
| Code | Manual parsing, `map`, `filter`, `reduceByKey` | Declarative `groupBy().agg()` |
| Execution time (this run) | ~0.71 s | ~0.63 s |

Timings vary slightly between runs. The advantage of DataFrames grows with larger datasets because Spark can optimize the whole query.

## Execution Plan, DAG and Spark UI
Run the script with `--keep-ui` to keep the Spark UI open at http://localhost:4040:
```bash
python sales_analysis.py --keep-ui
```
`explain(True)` prints the parsed, analyzed and optimized logical plans and the physical plan. In the optimized plan, Catalyst has pruned unused columns and pushed the filters (`IsNotNull`, `> 0`) down to the file scan. The groupBy introduces an `Exchange` (shuffle), which splits the job into two stages.

Screenshots (add yours to the `screenshots/` folder):

![Spark UI Jobs](screenshots/spark_ui_jobs.png)
![DAG Visualization](screenshots/dag.png)
![SQL Query Plan](screenshots/sql_plan.png)

## Lazy Evaluation
Spark does not execute transformations (`filter`, `groupBy`, `select`) when they are defined; it only builds a logical plan. Execution starts when an action (`show`, `count`, `collect`) is called. In the demo, defining the transformations took about 0.07 s (no job ran), while the action took about 0.4 s. Lazy evaluation lets Spark see the whole query before running it, so Catalyst can:
1. Push filters down towards the data source (predicate pushdown)
2. Read only the columns that are needed (column pruning)
3. Combine operations into fewer stages and generate optimized code (whole-stage code generation)

## How to Run
Requirements: Python 3, Java 8/11/17, PySpark
```bash
pip install pyspark
python gen_data.py          # optional: regenerates sales_data.csv
python sales_analysis.py
```
