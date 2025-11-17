package io.github.lustroit404.KidsDataScience.Analyze

import org.apache.spark.sql.DataFrame
import org.scalatest.Assertions.intercept


object MySQLAnalysisUtilTest extends App {
  // 测试1：查询表结构
  val tables = MySQLAnalysisUtil.getMySQLTables()
  assert(tables.nonEmpty, "❌ MySQL 未查询到表结构（请确保数据库已创建）")
  println("✅ MySQL 表结构查询测试通过！")

  // 测试2：执行 SELECT 查询
  val sql = "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA='kids_data_science' LIMIT 1"
  val (resultDF, columns) = MySQLAnalysisUtil.executeMySQLSQL(sql)
  assert(columns.sameElements(Array("TABLE_NAME")), "❌ 查询列名不匹配")
  println("✅ MySQL SELECT 测试通过！")

  // 测试3：禁止非 SELECT 语句
  val exception = intercept[RuntimeException] {
    MySQLAnalysisUtil.executeMySQLSQL("INSERT INTO test VALUES (1)")
  }
  assert(exception.getMessage.contains("只支持Select"), "❌ 未禁止非查询语句")
  println("✅ MySQL 权限控制测试通过！")

  // 关闭资源
  MySQLAnalysisUtil.closeSpark()
  println("🎯 所有 MySQL 测试完成！")
}