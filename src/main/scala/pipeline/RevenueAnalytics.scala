package pipeline

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

object RevenueAnalytics {
    def computeRevenueMetrics(df: DataFrame): DataFrame = {
        println("------------------------------COMPUTING REVENUE METRICS-----------------------------")

        // Daily Revenue Metrics
        val dailyRevenueMetricsDF = df.groupBy("Year", "Month", "Day")
            .agg(
                round(sum("Revenue"), 2).alias("DailyRevenue"),
                countDistinct("Invoice").alias("DailyOrders"),
                countDistinct("CustomerID").alias("DailyUniqueCustomers")
            )
            .orderBy(col("Year"), col("Month"), col("Day"))
        
        println("Daily revenue metrics (first 5 days):")
        dailyRevenueMetricsDF.show(5, false)

        // Month
        val monthlyRevenueMetricsDF = df.groupBy("Year", "Month")
            .agg(
                round(sum("Revenue"), 2).alias("MonthlyRevenue"),
                countDistinct("Invoice").alias("MonthlyOrders"),
                countDistinct("CustomerID").alias("MonthlyUniqueCustomers")
            )
            .orderBy(col("Year"), col("Month"))

        println("Monthly revenue metrics (first 5 months):")
        monthlyRevenueMetricsDF.show(5, false)

        val windowSpec = Window.orderBy(col("Year"), col("Month"))
        val monthlyGrowthDF = monthlyRevenueMetricsDF.withColumn("PrevMonthRevenue", lag("MonthlyRevenue", 1).over(windowSpec))
            .withColumn("MonthlyGrowth%", round((col("MonthlyRevenue") - col("PrevMonthRevenue")) / col("PrevMonthRevenue") * 100, 2))

        println("Monthly revenue growth:")
        monthlyGrowthDF.show(5, false)

        // Best performing month
        println("Best performing month:")
        monthlyRevenueMetricsDF.orderBy(col("MonthlyRevenue").desc).limit(1).show(false)

        dailyRevenueMetricsDF
    }
}