package io.github.lustroit404.KidsDataScience.Analyze

import org.apache.commons.io.FileUtils
import org.apache.spark.sql.DataFrame

import java.io.File

object AudioAnalysisUtilTest extends App {
  // 临时目录+测试数据初始化（一行搞定）
  val testAudioDir = s"${System.getProperty("java.io.tmpdir")}/test_audio"
  val dir = new File(testAudioDir)
  if (!dir.exists()) dir.mkdirs()
  new File(s"$testAudioDir/test1.mp3").createNewFile()
  new File(s"$testAudioDir/test2.wav").createNewFile()

  // 测试1：特征提取
  val audioDF: DataFrame = AudioAnalysisUtil.batchExtractFeatures(testAudioDir)
  assert(audioDF.count() >= 2, "❌ 音频特征提取失败：未找到足够文件")
  assert(audioDF.columns.sameElements(Array("audio_name", "sample_rate", "tempo", "mfcc_mean", "spectrogram_mean", "chroma_mean")), "❌ 特征列名不匹配")
  println("✅ 音频特征提取测试通过！")

  // 测试2：聚类分析
  val clusterDF = AudioAnalysisUtil.clusterAnalysis(audioDF, k = 2)
  assert(clusterDF.columns.contains("cluster_id"), "❌ 聚类结果缺少 cluster_id")
  assert(clusterDF.select("cluster_id").distinct().count() <= 2, "❌ 聚类数量超出指定 k 值")
  println("✅ 音频聚类测试通过！")

  // 资源清理（自动执行）
  FileUtils.deleteDirectory(dir)
  AudioAnalysisUtil.stopSpark()
  println("🎯 所有音频测试完成！")
}