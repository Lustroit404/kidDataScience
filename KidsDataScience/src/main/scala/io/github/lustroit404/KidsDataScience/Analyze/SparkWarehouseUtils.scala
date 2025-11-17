package io.github.lustroit404.KidsDataScience.Analyze

import org.apache.spark.sql.{SparkSession,DataFrame,Dataset,Row}
object SparkWarehouseUtils {
  //仅用于数仓查询，但可以跨界查到MySQL
  private val spark:SparkSession=
    SparkSession.builder()
      .master("local[*]")
      .appName("SparkWareHouseIndependentAnalyze")
      //.enableHiveSupport()
      .config("spark.sql.adaptive.enabled","true")
      .getOrCreate()


  /**
   * 注册数仓表为spark临时视图
   */
  def registerWarehouseTable(tableType:String,tablePath:String,
                             tempViewName:String):Unit={
    val df =tableType match{
      case "hive"=>spark.table(tablePath)
      case "hdfs"=>spark.read.format("parquet").load(tablePath)
      case "clickhouse"=>spark.read.format("jdbc")
        .option("url",tablePath)
        .option("dbtable","target_table")
        .option("user","default")
        .option("password","")
        .load()
      case _ =>throw new RuntimeException(s"不支持的数仓类型:$tableType")
    }
    df.createOrReplaceTempView(tempViewName)
  }

  /**
   * 只允许查询，暂不允许增删改（乐死）
   */
  def executeSparkSQL(sql:String):(DataFrame,Array[String])={
    try{
      if(!sql.trim.toLowerCase.startsWith("select"))
        throw new RuntimeException("只允许Select，小孩子不允许增删改")
      val resultDF=spark.sql(sql)
      (resultDF,resultDF.columns)
    }catch{
      case e:Exception=>
        throw new RuntimeException(s"Spark数仓查询失败：${e.getMessage}")
    }
  }

  /**
   * 获取所有注册的临时视图
   */
  def getSparkViews():Map[String,Array[String]]={
    import spark.implicits._
    spark.catalog.listTables().collect().map(_.name)
      .map{
        viewName=>
          val fields=spark.catalog
            .listColumns(viewName)
            .map(_.name)
            .collect()
          (viewName,fields)
      }.toMap
  }

  def closeSpark():Unit={
    if (spark!=null && !spark.sparkContext.isStopped)
      spark.stop()
  }
}
