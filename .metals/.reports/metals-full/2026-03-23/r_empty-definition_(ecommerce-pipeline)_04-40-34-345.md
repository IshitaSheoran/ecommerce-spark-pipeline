error id: file:///C:/ecommerce-pipeline/src/main/scala/pipeline/DataLoader.scala:option
file:///C:/ecommerce-pipeline/src/main/scala/pipeline/DataLoader.scala
empty definition using pc, found symbol in pc: 
semanticdb not found

found definition using fallback; symbol option
offset: 281
uri: file:///C:/ecommerce-pipeline/src/main/scala/pipeline/DataLoader.scala
text:
```scala
package pipeline

import org.apache.spark.sql.{DataFrame, SparkSession}

object DataLoader {
  def loadData(spark: SparkSession, path: String): DataFrame = {
    println(s"Loading data from: $path")

    spark.read
        .format("com.crealytics.spark.excel")
      .opt@@ion("header", "true")
      .option("inferSchema", "true")
      .csv(path)
  }
}
```


#### Short summary: 

empty definition using pc, found symbol in pc: 