package io.github.lustroit404.KidsDataScience.Analyze
import org.apache.spark.sql.{DataFrame, SparkSession}
import java.util.Properties

object MySQLAnalysisUtil {

  //仅用于MySQL链接：
  private val spark:SparkSession=SparkSession
    .builder()
    .master("local[*]")
    .appName("MySQLIndependentAnalysis")
    .config("spark.jars.packages","mysql:mysql-connector-java:8.0.33")
    .getOrCreate()

  //MySQL连接属性
  private def getMySQLParams():Map[String,String]={
    var params=Map[String,String]()
    params += ("url"->"jdbc:mysql://localhost:3308/kids_data_science")
    params +=("user"->"Lustroit404")
    params +=("password"->"DoubaoDB")
    params +=("driver"->"com.mysql.cj.jdbc.Driver")

    params
  }
  /**
   * 仅查询MySQL表格
   */
  def executeMySQLSQL(sql:String):(DataFrame,Array[String])={
    try{
      if(!sql.trim.toLowerCase().startsWith("select"))
        throw new RuntimeException("只支持Select")
      val resultDF=spark.read.format("jdbc")
        .options(getMySQLParams())
        .load
      (resultDF,resultDF.columns)

    }
    catch{
      case e:Exception=>
        throw new RuntimeException(s"MySQL查询失败:${e.getMessage}")
    }
  }
  /**
   * 获取MySQL所有表结构
   */

  def getMySQLTables():Map[String,Array[String]]={
    import spark.implicits._
    val jdbcParams=getMySQLParams()
    val dbName="kids_data_science"
    //查所有表名
    val tablesDF=spark.read.format("jdbc")
      .options(jdbcParams)
      .option("dbtable",s"(SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA='$dbName'" +
        s"AND TABLE_TYPE='BASE TABLE') AS temp")
      .load()
    //查字段
    tablesDF.select("TABLE_NAME").as[String].collect().map{
      tableName=>
        val fieldsDF=spark.read.format("jdbc")
          .options(jdbcParams)
          .option("dbtable",s"(SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS WHERE" +
            s"TABLE_SCHEMA='$dbName' AND TABLE_NAME='$tableName') AS temp")
          .load()
        (tableName,fieldsDF.select("COLUMN_NAME").as[String].collect())
    }.toMap
  }
  def closeSpark():Unit={
    if(spark!=null && !spark.sparkContext.isStopped)
      spark.stop()
  }
}
