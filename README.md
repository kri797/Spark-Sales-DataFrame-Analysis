# Spark Sales DataFrame Analysis

## 1. Project Overview
This project performs sales data analysis using **Apache Spark DataFrames** and Scala. It processes the Sample Superstore dataset to extract meaningful business insights through data cleaning, filtering, grouping, and aggregation.

## 2. Objectives
- Load and process a large CSV dataset using Apache Spark.
- Identify and handle missing or invalid values.
- Calculate total sales and category-wise revenue.
- Identify the top 5 products based on sales.
- Perform location-wise revenue analysis.
- Identify high-value transactions above ₹10,000.
- Compare RDD and DataFrame processing.
- Understand Spark execution plans and lazy evaluation.

## 3. Dataset Information
- Dataset: Sample Superstore
- File: `data/superstore_sales.csv`
- Total Records: 9,994
- Format: CSV
- Original sales currency: USD

## 4. Technologies Used
- Scala 2.12.18
- Apache Spark 3.5.3
- Spark SQL
- sbt 1.10.7
- Java 17

## 5. Key Features
1. CSV loading with schema inference.
2. Missing-value identification and data cleaning.
3. Unit price calculation.
4. Total revenue calculation.
5. Category-wise sales aggregation.
6. Top 5 products analysis.
7. State-wise revenue analysis.
8. High-value transaction identification.
9. RDD and DataFrame performance comparison.
10. Execution plan analysis using `explain(true)`.

## 6. Currency Conversion
The dataset contains sales values in USD. For identifying transactions above ₹10,000, an approximate USD-to-INR conversion rate of 92.9955 was used.

## 7. Spark Concepts Implemented
- DataFrame transformations and actions
- Grouping and aggregation
- Filtering and sorting
- Lazy evaluation
- Catalyst query optimization
- Execution plan analysis
- RDD lineage and debugging

## 8. How to Run the Project

Clone the repository:

```bash
git clone https://github.com/kri797/Spark-Sales-DataFrame-Analysis.git
```

Navigate to the project directory:

```bash
cd Spark_Sales_DataFrame_Assignment2
```

Run the application:

```bash
sbt run
```

## 9. Results
The project successfully processes the Superstore dataset and generates sales insights, including total revenue, category-wise revenue, top-selling products, state-wise sales, and high-value transactions.

## 10. Conclusion
This project demonstrates how Apache Spark DataFrames and Scala can be used for scalable data processing and business analytics. It also provides practical experience with Spark SQL, RDD comparison, query optimization, and execution plans.
