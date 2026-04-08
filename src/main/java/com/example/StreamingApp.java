package com.example;

import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;

public class StreamingApp {
    public static void main(String[] args) {
        System.out.println("Starting Spark Streaming Application...");

        // Robust cleanup: Delete both warehouse and checkpoint directories
        // before Spark session starts to ensure a completely fresh start.
        String[] dirsToCleanup = {"spark-warehouse/streaming_table", "spark-checkpoints/streaming_table"};
        for (String dirPath : dirsToCleanup) {
            File dir = new File(dirPath);
            if (dir.exists()) {
                try {
                    Files.walk(dir.toPath())
                        .sorted(Comparator.reverseOrder())
                        .map(Path::toFile)
                        .forEach(File::delete);
                    System.out.println("Cleaned up directory: " + dirPath);
                } catch (Exception e) {
                    System.err.println("Failed to cleanup directory " + dirPath + ": " + e.getMessage());
                }
            }
        }

        // Initialize Spark Session
        SparkSession spark = SparkSession.builder()
                .appName("Spark Streaming Demo")
                .master("local[*]")
                .getOrCreate();

        // Create a simple dataset
        Dataset<Row> df = spark.readStream()
                .format("rate")
                .option("rowsPerSecond", 10)
                .load();

        try {
            // Drop the table if it exists to avoid catalog sync issues
            spark.sql("DROP TABLE IF EXISTS streaming_table");

            String checkpointLocation = "spark-checkpoints/streaming_table";

            // Single Query using foreachBatch to handle multiple sinks (Table + Console)
            // This prevents "Concurrent Modification" errors.
            StreamingQuery query = df.writeStream()
                    .outputMode("append")
                    .option("checkpointLocation", checkpointLocation)
                    .foreachBatch((batchDF, batchId) -> {
                        // 1. Write to the table
                        batchDF.write()
                                .mode("append")
                                .format("parquet")
                                .saveAsTable("streaming_table");

                        // 2. Print to console
                        System.out.println("-------------------------------------------");
                        System.out.println("Batch: " + batchId);
                        System.out.println("-------------------------------------------");
                        batchDF.show();
                    })
                    .start();

            System.out.println("Streaming started! Live batches will appear below...");
            
            // Block until the stream is terminated
            query.awaitTermination();

        } catch (Exception e) {
            // Updated to catch all exceptions including IOException and StreamingQueryException
            e.printStackTrace();
        }

        // Stop the Spark session
        spark.stop();
    }
}
