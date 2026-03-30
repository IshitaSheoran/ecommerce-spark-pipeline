package pipeline

import org.apache.spark.sql.SparkSession

object Main extends App {

  val spark = SparkSession.builder()
    .appName("E-Commerce Pipeline")
    .master("local[*]") //runs on local machine ans uses all available CPU cores
    .getOrCreate()

  spark.sparkContext.setLogLevel("ERROR")

  val dataPath = "data/raw/online_retail_II.csv"
  val outputPath = "data/output/"

  // Step 1: Load data
  val rawDF = DataLoader.loadData(spark, dataPath)
  DataLoader.printInfo(rawDF)

  spark.conf.set("spark.sql.legacy.timeParserPolicy", "LEGACY")

  // Step 2: Clean data
  val cleanedDF = DataCleaner.cleanData(rawDF)
  DataCleaner.printDataSummary(rawDF, cleanedDF)

  cleanedDF.cache() // Cache cleaned data for reuse in analytics

  // Step 3: Customer analytics
  val customerDF = CustomerAnalytics.computeCustomerMetrics(cleanedDF)

  // Step 4: Product analytics
  val productDF = ProductAnalytics.computeProductMetrics(cleanedDF)

  // Step 5: Revenue analytics
  val revenueDF = RevenueAnalytics.computeRevenueMetrics(cleanedDF)

  // Step 6: Writing results
  println("------------------------------WRITING RESULTS-----------------------------")
  cleanedDF.write.mode("overwrite").partitionBy("Year", "Month").parquet(outputPath + "/cleaned_data")
  customerDF.write.mode("overwrite").partitionBy("Country").parquet(outputPath + "/customer_metrics")
  productDF.write.mode("overwrite").parquet(outputPath + "/product_metrics")
  revenueDF.write.mode("overwrite").partitionBy("Year", "Month").parquet(outputPath + "/revenue_metrics")

  cleanedDF.unpersist() // Unpersist cleaned data after analytics is done

  println("Pipeline execution completed successfully!")
  println(s"Results written to: $outputPath")

  spark.stop()
}