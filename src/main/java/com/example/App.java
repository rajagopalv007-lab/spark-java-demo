package com.example;

import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

public class App {
    public static void main(String[] args) {
        System.out.println("Starting Spark Application...");

        // Initialize Spark Session
        SparkSession spark = SparkSession.builder()
                .appName("Spark Demo")
                .master("local[*]")
                .getOrCreate();

        // Create a simple dataset
        Dataset<Row> df = spark.range(1, 11).toDF("number");

        System.out.println("Content of the dataset:");
        df.show();

        System.out.println("Processing complete.");

        // Stop the Spark session
        spark.stop();
    }
}
