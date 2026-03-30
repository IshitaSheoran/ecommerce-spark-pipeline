file:///C:/ecommerce-pipeline/src/main/scala/pipeline/Main.scala
empty definition using pc, found symbol in pc: 
semanticdb not found
empty definition using fallback
non-local guesses:
	 -spark/stop.
	 -spark/stop#
	 -spark/stop().
	 -scala/Predef.spark.stop.
	 -scala/Predef.spark.stop#
	 -scala/Predef.spark.stop().
offset: 462
uri: file:///C:/ecommerce-pipeline/src/main/scala/pipeline/Main.scala
text:
```scala
package pipeline

import org.apache.spark.sql.SparkSession

object Main extends App {

  val spark = SparkSession.builder()
    .appName("E-Commerce Pipeline")
    .master("local[*]") //runs on local machine ans uses all available CPU cores
    .getOrCreate()

  spark.sparkContext.setLogLevel("ERROR")

  val dataPath = "data/raw/online_retail_II.csv"

  val rawDF = DataLoader.loadData(spark, dataPath)
  DataLoader.printInfo(rawDF)

  spark.@@stop()
}
```


#### Short summary: 

empty definition using pc, found symbol in pc: 