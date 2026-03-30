file:///C:/ecommerce-pipeline/src/main/scala/pipeline/Main.scala
empty definition using pc, found symbol in pc: 
semanticdb not found
empty definition using fallback
non-local guesses:
	 -spark/sparkContext.
	 -scala/Predef.spark.sparkContext.
offset: 233
uri: file:///C:/ecommerce-pipeline/src/main/scala/pipeline/Main.scala
text:
```scala
package pipeline

import org.apache.spark.sql.SparkSession

object Main extends App {

  val spark = SparkSession.builder()
    .appName("E-Commerce Pipeline")
    .master("local[*]")
    .getOrCreate()

  spark.sparkConte@@xt.setLogLevel("ERROR")

  val dataPath = "data/raw/online_retail_II.xlsx"

  val rawDF = DataLoader.loadData(spark, dataPath)
  DataLoader.printInfo(rawDF)

  spark.stop()
}
```


#### Short summary: 

empty definition using pc, found symbol in pc: 