import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel

object SalesDataFrameAnalysis {
  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("Sales DataFrame Analysis")
      .master("local[*]")
      .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    val salesDF = spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv("data/superstore_sales.csv")

    println("\n1. DATASET SCHEMA")
    salesDF.printSchema()

    println("\n2. FIRST 10 RECORDS")
    salesDF.show(10, false)

    println("\n3. TOTAL RECORDS")
    println(salesDF.count())

    println("\n4. MISSING VALUES")
    salesDF.columns.foreach { c =>
      val missing = salesDF.filter(
        col(c).isNull || trim(col(c).cast("string")) === ""
      ).count()
      println(s"$c : $missing")
    }

    val cleanedDF = salesDF
      .filter(col("Order ID").isNotNull)
      .filter(col("Product Name").isNotNull)
      .filter(col("Category").isNotNull)
      .filter(col("State").isNotNull)
      .filter(col("Sales").isNotNull && col("Sales") >= 0)
      .filter(col("Quantity").isNotNull && col("Quantity") > 0)
      .withColumn("Unit Price", col("Sales") / col("Quantity"))
      .persist(StorageLevel.MEMORY_AND_DISK)

    println("\n5. CLEANED RECORDS")
    println(cleanedDF.count())

    println("\n6. TOTAL REVENUE")
    cleanedDF.agg(
      count("*").alias("Transactions"),
      sum("Sales").alias("Revenue"),
      avg("Sales").alias("Average Sales")
    ).show(false)

    println("\n7. CATEGORY-WISE REVENUE")
    cleanedDF.groupBy("Category")
      .agg(sum("Sales").alias("Revenue"))
      .orderBy(desc("Revenue"))
      .show(false)

    println("\n8. TOP 5 PRODUCTS")
    cleanedDF.groupBy("Product Name")
      .agg(sum("Sales").alias("Revenue"))
      .orderBy(desc("Revenue"))
      .limit(5)
      .show(false)

    println("\n9. STATE-WISE REVENUE")
    cleanedDF.groupBy("State")
      .agg(sum("Sales").alias("Revenue"))
      .orderBy(desc("Revenue"))
      .show(10, false)

    println("\n10. TRANSACTIONS ABOVE $1000")
    cleanedDF.filter(col("Sales") > 1000)
      .select("Order ID", "Product Name", "State", "Sales")
      .show(10, false)

    println("\n11. RDD VS DATAFRAME")
    val startRDD = System.nanoTime()
    val rddCount = cleanedDF.rdd.count()
    val rddTime = (System.nanoTime() - startRDD) / 1e6

    val startDF = System.nanoTime()
    val dfCount = cleanedDF.count()
    val dfTime = (System.nanoTime() - startDF) / 1e6

    println(s"RDD count: $rddCount, Time: $rddTime ms")
    println(s"DataFrame count: $dfCount, Time: $dfTime ms")

    println("\n12. EXECUTION PLAN")
    cleanedDF.groupBy("Category")
      .agg(sum("Sales"))
      .explain(true)

    println("\n13. RDD LINEAGE")
    println(cleanedDF.rdd.toDebugString)

  println("\nANALYSIS COMPLETED")
println("Spark UI available for 2 minutes...")
Thread.sleep(300000)

cleanedDF.unpersist()
spark.stop()
  }
}