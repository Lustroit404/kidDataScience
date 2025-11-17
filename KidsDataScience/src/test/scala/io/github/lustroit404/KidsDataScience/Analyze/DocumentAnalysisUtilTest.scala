package io.github.lustroit404.KidsDataScience.Analyze

import org.apache.commons.io.FileUtils
import org.apache.spark.sql.DataFrame

import java.io.File
import java.nio.charset.StandardCharsets

object DocumentAnalysisUtilTest extends App {
  // 初始化测试文档
  val testDocDir = s"${System.getProperty("java.io.tmpdir")}/test_doc"
  new File(testDocDir).mkdirs()
  FileUtils.writeStringToFile(new File(s"$testDocDir/positive.txt"), "厉害 牛批 漂亮", StandardCharsets.UTF_8)
  FileUtils.writeStringToFile(new File(s"$testDocDir/negative.txt"), "垃圾 烂 恶心", StandardCharsets.UTF_8)

  // 测试1：特征提取（关键词+情感得分）
  val docDF: DataFrame = DocumentAnalysisUtil.batchExtractDocFeatures(testDocDir)
  assert(docDF.count() == 2, "❌ 文档数量不匹配")
  assert(docDF.select("keywords").first().getString(0).nonEmpty, "❌ 未提取到关键词")
  assert(docDF.filter("doc_name='positive.txt'").select("sentiment_score").first().getDouble(0) > 0, "❌ 正面文档情感得分异常")
  println("✅ 文档特征提取测试通过！")

  // 测试2：聚类正确性
  val clusterDF = DocumentAnalysisUtil.docClusterAnalysis(docDF, k = 2)
  val posCluster = clusterDF.filter("doc_name='positive.txt'").select("doc_cluster_id").first().getInt(0)
  val negCluster = clusterDF.filter("doc_name='negative.txt'").select("doc_cluster_id").first().getInt(0)
  assert(posCluster != negCluster, "❌ 正负情感文档未正确聚类")
  println("✅ 文档聚类测试通过！")

  // 清理资源
  FileUtils.deleteDirectory(new File(testDocDir))
  DocumentAnalysisUtil.closeSpark()
  println("🎯 所有文档测试完成！")
}