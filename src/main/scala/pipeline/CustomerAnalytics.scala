package pipeline

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

object CustomerAnalytics {
  def computeCustomerMetrics(df: DataFrame): DataFrame = {
    println("------------------------------COMPUTING CUSTOMER METRICS-----------------------------")

    val customerMetricsDF = df.groupBy("CustomerID", "Country")
      .agg(
        countDistinct("Invoice").alias("TotalOrders"),
        round(sum("Revenue"), 2).alias("TotalRevenue"),
        round(avg("Revenue"), 2).alias("AvgOrderValue"),
        min("InvoiceDate").alias("FirstPurchaseDate"),
        max("InvoiceDate").alias("LastPurchaseDate")
      )
    
    // customerMetricsDF.show(5, false)

    val windowSpec = Window.orderBy(desc("TotalRevenue"))
    val rankedDF = customerMetricsDF.withColumn("Rank", rank().over(windowSpec))
    
    // rankedDF.show(5, false)

    // Top 10 customers by revenue
    println("Top 10 customers by revenue:")
    rankedDF.orderBy(col("TotalRevenue").desc).show(10, false)

    // Repeated Customers
    val repeatedCutomersDF = customerMetricsDF.filter(col("TotalOrders") > 1)
    println(s"Number of repeated customers (2+ orders): ${repeatedCutomersDF.count()}")

    // One-time Customers
    val oneTimeCustomersDF = customerMetricsDF.filter(col("TotalOrders") === 1)
    println(s"Number of one-time customers (1 order): ${oneTimeCustomersDF.count()}")

    // Customer Segmentation based on revenue
    val customerSegmentsDF = customerMetricsDF.withColumn("CustomerSegment", when(col("TotalRevenue") >= 100000, "Platinum")
      .when(col("TotalRevenue") >= 50000, "Gold")
      .when(col("TotalRevenue") >= 10000, "Silver")
      .otherwise("Bronze"))

    // customerSegmentsDF.show(5, false)

    println("Customer segments distribution:")
    customerSegmentsDF.groupBy("CustomerSegment")
      .agg(count("*").alias("CustomerCount"), round(sum("TotalRevenue"), 2).alias("SegmentRevenue"))
      .orderBy(col("SegmentRevenue").desc)
      .show(false)

    customerSegmentsDF
  }
}