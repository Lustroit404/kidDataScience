package io.github.lustroit404.KidsDataScience.Analyze

import org.apache.spark.sql.DataFrame
import org.apache.commons.io.FileUtils
import java.io.File
import javax.imageio.ImageIO
import java.awt.image.BufferedImage
import java.awt.Color

object ImageAnalysisUtilTest extends App {
  // 1. 初始化：创建临时目录+自动生成2张不同的测试图片（一张小图、一张大图，特征差异明显）
  val testImageDir = s"${System.getProperty("java.io.tmpdir")}/test_image"
  val dir = new File(testImageDir)
  if (dir.exists()) FileUtils.deleteDirectory(dir) // 先清理旧目录
  dir.mkdirs()

  // 生成测试图1：100x100 红色小图
  val smallImg = new BufferedImage(100, 100, BufferedImage.TYPE_INT_RGB)
  val g1 = smallImg.createGraphics()
  g1.setColor(Color.RED)
  g1.fillRect(0, 0, 100, 100)
  ImageIO.write(smallImg, "jpg", new File(s"$testImageDir/small_red.jpg"))

  // 生成测试图2：300x300 蓝色大图
  val bigImg = new BufferedImage(300, 300, BufferedImage.TYPE_INT_RGB)
  val g2 = bigImg.createGraphics()
  g2.setColor(Color.BLUE)
  g2.fillRect(0, 0, 300, 300)
  ImageIO.write(bigImg, "png", new File(s"$testImageDir/big_blue.png"))

  // 2. 测试1：图片加载+特征提取（高度、宽度、像素特征）
  val imageDF: DataFrame = ImageAnalysisUtil.loadImages(testImageDir)
  assert(imageDF.count() == 2, s"❌ 图片加载失败：实际加载${imageDF.count()}张，预期2张")

  // 验证小图尺寸
  val smallImgRow = imageDF.filter("image_path like '%small_red.jpg'").first()
  assert(smallImgRow.getInt(smallImgRow.fieldIndex("height")) == 100, "❌ 小图高度异常")
  assert(smallImgRow.getInt(smallImgRow.fieldIndex("width")) == 100, "❌ 小图宽度异常")

  // 验证大图尺寸
  val bigImgRow = imageDF.filter("image_path like '%big_blue.png'").first()
  assert(bigImgRow.getInt(bigImgRow.fieldIndex("height")) == 300, "❌ 大图高度异常")
  println("✅ 图片加载+特征提取测试通过！")

  // 3. 测试2：聚类分析（不同尺寸/颜色图片应分属不同聚类）
  val clusterDF = ImageAnalysisUtil.imageClusterAnalysis(imageDF, k = 2)
  val smallClusterId = clusterDF.filter("image_path like '%small_red.jpg'")
    .select("image_cluster_id").first().getInt(0)
  val bigClusterId = clusterDF.filter("image_path like '%big_blue.png'")
    .select("image_cluster_id").first().getInt(0)

  assert(smallClusterId != bigClusterId, "❌ 不同特征图片未正确聚类")
  println("✅ 图片聚类测试通过！")

  // 4. 自动清理资源（无需手动删文件）
  FileUtils.deleteDirectory(dir)
  ImageAnalysisUtil.closeSpark()
  println("🎯 所有图片测试完成！")
}