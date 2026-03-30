package pipeline

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

object DataCleaner {
  def cleanData(df: DataFrame): DataFrame = {
    println("------------------------------CLEANING DATA-----------------------------")
    println(s"Number of records before cleaning: ${df.count()}")

    // Remove records with null CustomerID or InvoiceNo
    val cleanedDF = df.withColumnRenamed("Customer ID", "CustomerID") // Rename column from Customer ID to CustomerID
        .filter(col("CustomerID").isNotNull && col("Invoice").isNotNull) // Remove records with null CustomerID or InvoiceNo
        .filter(!col("Invoice").startsWith("c")) // Remove cancelled orders
        .filter(col("Quantity") > 0) // Remove records with negative quantity
        .filter(col("Price") > 0) // Remove records with negative price
        .dropDuplicates() // Remove duplicate records

    val addColDF = cleanedDF.withColumn("Revenue", round(col("Quantity") * col("Price"), 2)) // Add revenue column
        .withColumn("Year", year(col("InvoiceDate"))) // Add year column
        .withColumn("Month", month(col("InvoiceDate"))) // Add month column
        .withColumn("Day", dayofmonth(col("InvoiceDate"))) // Add day column

    println(s"Number of records after cleaning: ${addColDF.count()}")
    println(s"Number of records removed: ${df.count() - addColDF.count()}")
    addColDF
  }

  def printDataSummary(rawDF: DataFrame, cleanDF: DataFrame): Unit = {
    println("------------------------------DATA QUALITY SUMMARY-----------------------------")
    val totalCount = rawDF.count()
    val cleanedCount = cleanDF.count()

    // Null InvoiceNo
    val nullInvoiceCount = rawDF.filter(col("Invoice").isNull).count()
    println(s"Rows with null InvoiceNo: $nullInvoiceCount (${(nullInvoiceCount * 100.0 / totalCount).formatted("%.2f")}%)")

    // Null CustomerID
    val nullCustomerCount = rawDF.filter(col("Customer ID").isNull).count()
    println(s"Rows with null CustomerID: $nullCustomerCount (${(nullCustomerCount * 100.0 / totalCount).formatted("%.2f")}%)")

    // Cancelled Orders
    val cancelledCount = rawDF.filter(col("Invoice").startsWith("c")).count()
    println(s"Cancelled orders: $cancelledCount (${(cancelledCount * 100.0 / totalCount).formatted("%.2f")}%)")

    // Negative Quantity
    val negativeQuantityCount = rawDF.filter(col("Quantity") < 0).count()
    println(s"Rows with negative quantity: $negativeQuantityCount (${(negativeQuantityCount * 100.0 / totalCount).formatted("%.2f")}%)")

    // Negative Price
    val negativePriceCount = rawDF.filter(col("Price") < 0).count()
    println(s"Rows with negative price: $negativePriceCount (${(negativePriceCount * 100.0 / totalCount).formatted("%.2f")}%)")

    // Duplicates
    val duplicateCount = rawDF.count() - rawDF.dropDuplicates().count()
    println(s"Duplicate records: $duplicateCount (${(duplicateCount * 100.0 / totalCount).formatted("%.2f")}%)")

    // Top 5 countries by revenue
    println("Top 5 countries by revenue:")
    cleanDF.groupBy("Country")
        .agg(round(sum("Revenue"), 2).alias("TotalRevenue"))
        .orderBy(col("TotalRevenue").desc)
        .show(5, false)

    println("Sample of cleaned data:")
    cleanDF.show(5, false)
  }
}