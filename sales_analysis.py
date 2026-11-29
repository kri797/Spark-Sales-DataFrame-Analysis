"""
Assignment 2: Sales Data Processing and Business Intelligence Using Spark DataFrames
Run:  python sales_analysis.py [--keep-ui]    (--keep-ui keeps Spark UI open at http://localhost:4040)
"""
import sys, time
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("SalesAnalysis").master("local[*]").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
sc = spark.sparkContext

# ---- Task 2: create DataFrame from CSV
df = spark.read.csv("sales_data.csv", header=True, inferSchema=True)

# ---- Task 3a: schema and structure
print("=== Schema ==="); df.printSchema()
print("Total records:", df.count()); df.show(5)

# ---- Task 3b: missing / invalid values
print("=== Missing (null) values per column ===")
df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns]).show()
print("=== Invalid values (Quantity <= 0 or UnitPrice <= 0) ===")
df.filter((F.col("QuantitySold") <= 0) | (F.col("UnitPrice") <= 0)).show()

# Clean: drop rows with nulls or invalid numbers
clean = (df.dropna().filter((F.col("QuantitySold") > 0) & (F.col("UnitPrice") > 0))
           .withColumn("TransactionDate", F.to_date("TransactionDate")))
print("Records after cleaning:", clean.count())

# ---- Task 3c: total sales amount per transaction
sales = clean.withColumn("TotalSales", F.round(F.col("QuantitySold") * F.col("UnitPrice"), 2))
print("=== Total sales amount per transaction ===")
sales.select("TransactionID", "ProductName", "QuantitySold", "UnitPrice", "TotalSales").show(10)

# ---- Task 3d: revenue by category
print("=== Revenue by product category ===")
sales.groupBy("Category").agg(F.round(F.sum("TotalSales"), 2).alias("TotalRevenue")) \
     .orderBy(F.desc("TotalRevenue")).show()

# ---- Task 3e: top 5 best-selling products (by quantity sold)
print("=== Top 5 best-selling products (by quantity) ===")
sales.groupBy("ProductName").agg(F.sum("QuantitySold").alias("TotalQuantity"),
                                 F.round(F.sum("TotalSales"), 2).alias("Revenue")) \
     .orderBy(F.desc("TotalQuantity")).limit(5).show(truncate=False)

# ---- Task 3f: location-wise revenue
print("=== Location-wise revenue ===")
sales.groupBy("StoreLocation").agg(F.round(F.sum("TotalSales"), 2).alias("TotalRevenue")) \
     .orderBy(F.desc("TotalRevenue")).show()

# ---- Task 3g: transactions above Rs. 10,000
high = sales.filter(F.col("TotalSales") > 10000)
print(f"=== Transactions with total sales > Rs.10,000: {high.count()} ===")
high.select("TransactionID", "ProductName", "StoreLocation", "TotalSales").orderBy(F.desc("TotalSales")).show(10)

# ---- Task 4: grouping, aggregation, sorting, filtering (combined)
print("=== Category x Location: avg sale, count (only groups with revenue > 50,000) ===")
(sales.groupBy("Category", "StoreLocation")
      .agg(F.count("*").alias("Transactions"), F.round(F.avg("TotalSales"), 2).alias("AvgSale"),
           F.round(F.sum("TotalSales"), 2).alias("Revenue"))
      .filter(F.col("Revenue") > 50000).orderBy(F.desc("Revenue")).show(10))
print("=== Monthly revenue ===")
(sales.withColumn("Month", F.date_format("TransactionDate", "yyyy-MM")).groupBy("Month")
      .agg(F.round(F.sum("TotalSales"), 2).alias("Revenue")).orderBy("Month").show(12))

# ---- Task 5: RDD vs DataFrame (same job: revenue per category)
def timeit(fn):
    t = time.time(); r = fn(); return r, time.time() - t

def rdd_job():
    raw = sc.textFile("sales_data.csv"); header = raw.first()
    def parse(line):
        p = line.split(",")
        try:   # same cleaning as the DataFrame job: no empty fields, quantity > 0, price > 0
            return (p[2], int(p[4]) * float(p[5])) if all(p) and len(p) == 7 and int(p[4]) > 0 and float(p[5]) > 0 else None
        except Exception: return None
    return (raw.filter(lambda l: l != header).map(parse).filter(lambda x: x is not None)
               .reduceByKey(lambda a, b: a + b).collect())

def df_job():
    return (spark.read.csv("sales_data.csv", header=True, inferSchema=True).dropna()
                 .filter((F.col("QuantitySold") > 0) & (F.col("UnitPrice") > 0))
                 .groupBy("Category").agg(F.sum(F.col("QuantitySold") * F.col("UnitPrice"))).collect())

rdd_job(); df_job()                       # warm-up
rdd_res, rdd_t = timeit(rdd_job); df_res, df_t = timeit(df_job)
print("=== RDD vs DataFrame: revenue per category ===")
print("RDD result      :", sorted((k, round(v, 2)) for k, v in rdd_res))
print("DataFrame result:", sorted((r[0], round(r[1], 2)) for r in df_res))
print(f"RDD time: {rdd_t:.3f}s | DataFrame time: {df_t:.3f}s")

# ---- Task 6: execution plan / DAG (view the DAG visually in Spark UI -> SQL / Jobs tab)
print("=== Execution plan (explain) ===")
agg = sales.groupBy("Category").agg(F.sum("TotalSales").alias("Revenue"))
agg.explain(True)
agg.collect()

# ---- Task 7: lazy evaluation
print("=== Lazy evaluation demo ===")
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
explicit_schema = StructType([StructField(n, StringType()) for n in ["TransactionID", "ProductName", "Category", "StoreLocation"]]
                             + [StructField("QuantitySold", IntegerType()), StructField("UnitPrice", IntegerType()),
                                StructField("TransactionDate", StringType())])
t = time.time()   # explicit schema -> reading the file does not trigger a job
lazy = (spark.read.csv("sales_data.csv", header=True, schema=explicit_schema)
             .filter(F.col("QuantitySold") > 2).groupBy("StoreLocation").count())   # transformations only
print(f"Transformations defined in {time.time()-t:.3f}s  (no job has run yet - plan only)")
t = time.time(); lazy.show(); print(f"Action (show) triggered execution in {time.time()-t:.3f}s")

print("""
How Spark optimizes DataFrame queries (Catalyst + Tungsten):
1. Logical plan is built from the transformations, nothing executes until an action is called.
2. Catalyst applies rule-based optimizations: predicate pushdown, column pruning, constant folding.
3. A physical plan is chosen (cost-based) and compiled with whole-stage code generation (Tungsten).
4. The plan is split into stages at shuffle boundaries (e.g. groupBy) and run as parallel tasks.
""")

if "--keep-ui" in sys.argv:
    input("Spark UI available at http://localhost:4040 - take screenshots, then press Enter to exit...")
spark.stop()
