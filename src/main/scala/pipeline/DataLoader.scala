package pipeline

import org.apache.spark.sql.{DataFrame, SparkSession}

object DataLoader {
  def loadData(spark: SparkSession, path: String): DataFrame = {
    println("-----------------------------LOADING DATA-----------------------------")
    println(s"Loading data from: $path")

    spark.read
      .option("header", "true")
      .option("inferSchema", "true")
      .csv(path)
  }

  def printInfo(df: DataFrame): Unit = {
    println("DataFrame Schema:")
    df.printSchema()
    println(s"Number of records: ${df.count()}")
    println("Sample data:")
    df.show(5)
  }
}