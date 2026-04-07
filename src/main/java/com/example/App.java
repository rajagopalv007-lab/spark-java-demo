package com.example;

import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import static org.apache.spark.sql.functions.*;

public class App {
    public static void main(String[] args) {
        System.out.println("Starting Spark Application...");

        // Initialize Spark Session
        SparkSession spark = SparkSession.builder()
                .appName("Spark Demo")
                .master("local[*]")
                .getOrCreate();

        // Create a simple dataset
        // Dataset<Row> df = spark.range(1, 11).toDF("number");

        // processJson(spark);
        processPeopleJson(spark);

        // Stop the Spark session
        spark.stop();
    }

    private static void processParquet(SparkSession spark) {
        Dataset<Row> usersDF = spark.read()
                .load("/usr/local/bin/spark/spark-4.1.1-bin-hadoop3/examples/src/main/resources/users.parquet");

        // select name and favorite_numbers and save it to a file
        usersDF.select("name", "favorite_numbers").write().save("namesAndFavNumbers.parquet");

        System.out.println("Content of the dataset:");
        usersDF.show();

        System.out.println("Processing complete.");
    }

    private static void processJson(SparkSession spark) {
        Dataset<Row> peopleDF = spark.read().format("json")
                .load("/usr/local/bin/spark/spark-4.1.1-bin-hadoop3/examples/src/main/resources/people.json");
        peopleDF.show();
        System.out.println("Saving to table ");
        saveAsTable(spark, peopleDF);
        System.out.println("Reading from table");
        readAsTable(spark);
        // peopleDF.select("name",
        // "age").write().format("parquet").save("namesAndAges.parquet");
    }

    private static void saveAsTable(SparkSession spark, Dataset<Row> df) {
        df.write().option("path", "/tmp/people_folder").mode("overwrite").saveAsTable("people_data");
    }

    private static void readAsTable(SparkSession spark) {
        Dataset<Row> peopleDF = spark.table("people_data");
        peopleDF.show();
    }

    private static void processPeopleJson(SparkSession spark) {
        String path = "src/main/resources/people.json";
        Dataset<Row> peopleDF = spark.read()
                .option("multiLine", true)
                .json(path);
        peopleDF.show();
        // Show distinct hobbies. Note that hobbies is an array.
        System.out.println("Distinct hobbies:");
        Dataset<Row> distinctHobbiesDF = peopleDF.select(explode(col("hobbies")).as("hobby"))
                .distinct();
        distinctHobbiesDF.show();

        // Show people with age > 30
        System.out.println("People with age > 30:");
        Dataset<Row> peopleOver30DF = peopleDF.filter(peopleDF.col("age").gt(30));
        peopleOver30DF.show();
    }

}
