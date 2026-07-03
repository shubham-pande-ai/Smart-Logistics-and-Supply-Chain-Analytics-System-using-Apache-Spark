#!/usr/bin/env python3
"""
Smart Logistics and Supply Chain Analytics System using Apache Spark
Main PySpark Execution Script
"""

import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, when
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.classification import LogisticRegression

def main():
    print("=" * 60)
    print("Starting Smart Logistics & Supply Chain Analytics System")
    print("=" * 60)

    # Q1. Spark Initialization and Data Loading
    print("\n[Q1] Initializing Spark Session...")
    spark = SparkSession.builder \
        .appName("SmartLogistics") \
        .config("spark.sql.shuffle.partitions", "4") \
        .getOrCreate()
    
    # Check if dataset exists
    data_path = "supply_chain_data.csv"
    if not os.path.exists(data_path):
        print(f"Error: Dataset not found at {data_path}!", file=sys.stderr)
        sys.exit(1)

    print(f"Loading logistics dataset from: {data_path}")
    df = spark.read.csv(data_path, header=True, inferSchema=True)
    df.cache() # Cache for faster operations
    print(f"Dataset schema loaded. Total records: {df.count()}")

    # Q2. RDD Implementation
    print("\n[Q2] Creating RDDs and performing transformations...")
    rdd = df.rdd
    rdd_filtered = rdd.filter(lambda row: row["Routes"] == "Route A")
    route_a_count = rdd_filtered.count()
    print(f"Route A Shipment Count: {route_a_count}")

    # Q3. Key-Value Operations and Persistence
    print("\n[Q3] Implementing Key-Value Operations & RDD Persistence...")
    # Map to (Location, Costs) -> Reduce by key to get total cost per location
    kv_rdd = rdd.map(lambda row: (row["Location"], float(row["Costs"])))
    reduced_rdd = kv_rdd.reduceByKey(lambda a, b: a + b)
    reduced_rdd.persist()
    print("Total Cost per Location:")
    for loc, cost in reduced_rdd.collect():
        print(f"  - {loc}: ${cost:,.2f}")

    # Q4. Spark DataFrame Operations
    print("\n[Q4] Performing DataFrame filtering, grouping, and aggregation...")
    # Filter high costs (> 500), group by product type, and calculate average lead times
    df_filtered = df.filter(df["Costs"] > 500)
    df_agg = df_filtered.groupBy("Product type").agg(avg("Lead time").alias("Avg_Lead_Time"))
    df_agg.show()

    # Q5. Exploratory Data Analysis and Spark SQL
    print("\n[Q5] Executing Spark SQL Analytics...")
    df.createOrReplaceTempView("logistics")

    # 1. Delivery & Delay Analysis (Assuming Lead time > 15 means delayed)
    print("\n--- 1. Delivery & Delay Analysis ---")
    spark.sql("""
        SELECT `Product type`, ROUND(AVG(`Lead time`), 2) as Avg_Lead_Days,
               SUM(CASE WHEN `Lead time` > 15 THEN 1 ELSE 0 END) as Delayed_Shipments
        FROM logistics GROUP BY `Product type`
    """).show()

    # 2. Warehouse Utilization & Costs by Region/Location
    print("\n--- 2. Warehouse Utilization & Costs by Region ---")
    spark.sql("""
        SELECT Location, SUM(`Stock levels`) as Total_Stock, ROUND(AVG(`Costs`), 2) as Avg_Cost
        FROM logistics GROUP BY Location
    """).show()

    # 3. Fuel/Transportation Trends (Using Shipping costs as proxy)
    print("\n--- 3. Fuel & Transportation Cost Trends ---")
    spark.sql("""
        SELECT `Shipping carriers`, ROUND(AVG(`Shipping costs`), 2) as Avg_Shipping_Cost
        FROM logistics GROUP BY `Shipping carriers`
    """).show()

    # Q6. ETL Pipeline Development
    print("\n[Q6] Executing ETL Pipeline...")
    output_dir = "processed_logistics"
    print(f"Running ETL and exporting Parquet to: {output_dir}")
    
    def run_etl(input_df):
        # Transform: Add a performance classification based on lead time
        transformed_df = input_df.withColumn(
            "Performance",
            when(col("Lead time") <= 10, "Efficient").otherwise("Delayed")
        )
        # Load: Save processed data to a parquet directory
        transformed_df.write.mode("overwrite").parquet(output_dir)
        return transformed_df

    processed_df = run_etl(df)
    print("ETL job completed successfully. Verify directory creation.")

    # Q7. Machine Learning Implementation
    print("\n[Q7] Training Machine Learning Model (Predicting Delays)...")
    # Predict if a shipment is "Delayed" (Lead time > 10) based on Stock levels and Costs
    ml_df = df.withColumn("Label", when(col("Lead time") > 10, 1).otherwise(0))

    assembler = VectorAssembler(inputCols=["Stock levels", "Costs"], outputCol="features")
    ml_data = assembler.transform(ml_df).select("features", "Label")

    # Split dataset into Train and Test (80/20 split) for robust validation
    train_data, test_data = ml_data.randomSplit([0.8, 0.2], seed=42)
    print(f"Data Split: Train size = {train_data.count()}, Test size = {test_data.count()}")

    lr = LogisticRegression(featuresCol="features", labelCol="Label")
    lr_model = lr.fit(train_data)
    print("Logistic Regression Model trained successfully.")

    # Make predictions on test data
    predictions = lr_model.transform(test_data)

    # Evaluate Model Accuracy
    total_test = test_data.count()
    if total_test > 0:
        correct_predictions = predictions.filter(predictions.Label == predictions.prediction).count()
        accuracy = correct_predictions / total_test
        print(f"Model Accuracy on Test Data: {accuracy * 100:.2f}%")
    else:
        print("Warning: Test dataset is empty. Cannot evaluate accuracy.")

    print("\n" + "=" * 60)
    print("Smart Logistics Analytics Execution Finished Successfully")
    print("=" * 60)

    # Stop Spark Session
    spark.stop()

if __name__ == "__main__":
    main()
