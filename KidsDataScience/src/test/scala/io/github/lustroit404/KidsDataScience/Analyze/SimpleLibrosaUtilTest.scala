package io.github.lustroit404.KidsDataScience.Analyze

import java.io.{File, BufferedWriter, FileWriter}
import org.apache.commons.io.FileUtils

object SimpleLibrosaUtilTest extends App {
  // 1. 初始化：生成临时测试音频（用空WAV文件模拟，或用真实小音频）
  val testAudioPath = s"${System.getProperty("java.io.tmpdir")}/test_librosa.wav"
  val testFile = new File(testAudioPath)

  // 生成合法WAV文件头（避免Librosa加载失败，核心是让文件能被识别）
  if (!testFile.exists()) {
    val writer = new BufferedWriter(new FileWriter(testFile))
    // 简单WAV文件头占位（实际可替换为真实小音频路径，测试更准）
    writer.write("RIFF????WAVEfmt ????data????")
    writer.close()
  }

  // 2. 测试1：Python环境校验（Librosa是否安装）
  val envTest = SimpleLibrosaUtil.extractAudioFeatures(testAudioPath)
  assert(!envTest.contains("Python执行错误"), s"❌ Python环境异常：$envTest")
  assert(!envTest.contains("特征提取失败"), s"❌ Librosa未安装或调用失败：$envTest")
  println("✅ Python+Librosa环境校验通过！")

  // 3. 测试2：特征提取结果有效性（是否包含关键特征字段）
  val features = SimpleLibrosaUtil.extractAudioFeatures(testAudioPath)
  val requiredFeatures = Array("采样率", "节奏", "MFCC均值", "梅尔图谱均值", "音高分布均值")
  requiredFeatures.foreach { feat =>
    assert(features.contains(feat), s"❌ 未提取到$feat，返回结果：$features")
  }
  println("✅ 音频特征提取字段完整性测试通过！")

  // 4. 测试3：特征值解析有效性（避免返回空值或非法格式）
  val sampleRateMatch = """采样率:(\d+)Hz""".r.findFirstMatchIn(features)
  val tempoMatch = """节奏:(\d+\.?\d+)""".r.findFirstMatchIn(features)
  assert(sampleRateMatch.isDefined, "❌ 采样率格式非法，无法解析数字")
  assert(tempoMatch.isDefined, "❌ 节奏格式非法，无法解析数字")
  println("✅ 特征值格式有效性测试通过！")

  // 5. 自动清理资源
  FileUtils.deleteQuietly(testFile)
  println("🎯 所有SimpleLibrosaUtil测试完成！")
}