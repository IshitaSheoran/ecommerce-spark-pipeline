package pipeline

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

object ProductAnalytics {
    def computeProductMetrics(df: DataFrame): DataFrame = {
        println("------------------------------COMPUTING PRODUCT METRICS-----------------------------")

        val productMetricsDF = df.groupBy("StockCode", "Description")
            .agg(
                countDistinct("Invoice").alias("TotalOrders"),
                round(sum("Revenue"), 2).alias("TotalRevenue"),
                round(sum("Quantity"), 2).alias("TotalQuantity"),
                round(avg("Price"), 2).alias("AvgPrice")
            )
        
        // productMetricsDF.show(5, false)

        val windowSpec = Window.orderBy(desc("TotalQuantity"))
        val rankedDF = productMetricsDF.withColumn("Rank", rank().over(windowSpec))
        
        // rankedDF.show(5, false)

        // Top 10 products sold by quantity
        println("Top 10 products sold by quantity:")
        rankedDF.orderBy(col("TotalQuantity").desc).show(10, false)

        // Top 10 products by revenue
        println("Top 10 products by revenue:")
        rankedDF.orderBy(col("TotalRevenue").desc).show(10, false)

        // Product ordered only once
        val oneTimeProductDF = productMetricsDF.filter(col("TotalOrders") === 1)
        println(s"Number of products ordered only once: ${oneTimeProductDF.count()}")

        // Product Segmentation based on revenue
        val productSegmentsDF = productMetricsDF.withColumn("ProductSegment", when(col("TotalRevenue") >= 100000, "High Value")
            .when(col("TotalRevenue") >= 50000, "Medium Value")
            .otherwise("Low Value"))

        println("Product segments distribution:")
        productSegmentsDF.groupBy("ProductSegment")
            .agg(count("*").alias("ProductCount"), round(sum("TotalRevenue"), 2).alias("SegmentRevenue"))
            .orderBy(col("SegmentRevenue").desc)
            .show(false)

        productSegmentsDF
    }
}