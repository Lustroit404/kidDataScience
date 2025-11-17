package io.github.lustroit404.KidsDataScience.Analyze

import org.apache.spark.sql.{SparkSession,DataFrame}
import org.apache.spark.sql.functions._
import org.apache.spark.ml.feature.VectorAssembler
import org.apache.spark.ml.clustering.KMeans
import org.knowm.xchart.style.Styler
import org.knowm.xchart.{XYChart,CategoryChart,QuickChart,SwingWrapper}
import io.github.lustroit404.KidsDataScience.Analyze.SimpleLibrosaUtil
import java.util.Arrays
import java.io.File
object AudioAnalysisUtil {
  //
  private val spark:SparkSession=SparkSession.builder
    .master("local[*]")
    .appName("AudioFeature")
    .getOrCreate()
  import spark.implicits._
  /**
   * 批量处理文件
   */
  def batchExtractFeatures(audioDir:String):DataFrame={
    val audioFiles=new File(audioDir).listFiles()
      .filter(file=>file.isFile&&file.getName.matches(".*\\.(mp3|wav|m4a|flac)"))

    //
    val featureList=audioFiles.map{
      file=>
        val features=parseFeatures(SimpleLibrosaUtil.extractAudioFeatures(file.getAbsolutePath()))
        (file.getName,features._1,features._2,
        features._3,features._4,features._5)

    }
    featureList.toSeq.toDF(
      "audio_name","sample_rate","tempo","mfcc_mean","spectrogram_mean","chroma_mean"
    )
  }

  /**
   * 特征统计分析，方差，均值和相关性
   * @return 统计结果DataFrame
   */
  def statAnalysis(featureDF:DataFrame):DataFrame={
    import spark.implicits._
    //要的是数值型特征列
    val numericCols=Array("sample_rate","tempo","spectrogram_mean","chroma_mean")
    //基础统计
    val basicStats=featureDF.select(numericCols.map(col):_*)
      .describe()
      .withColumnRenamed("summary","stat_type")
    //MFCC相关性分析
    val mfccCol=col("mfcc_mean").getItem(0).alias("mfcc_1")
    val mfccTempoCorr=featureDF.select(mfccCol,
      col("tempo"),
      col("chroma_mean")
    ).stat.corr("mfcc_1","tempo")

    val mfccChromaCorr=featureDF.select(mfccCol,col("chroma_mean"))
      .stat
      .corr("mfcc_1","chroma_mean")

    val corrDF=spark.createDataFrame(Seq(Tuple2(mfccTempoCorr,mfccChromaCorr)))
      .toDF("corr_mfcc_tempo","corr_mfcc_chroma")

    //统计结果合并
    basicStats.crossJoin(corrDF)
  }
  /**
   * @param featureDF 特征DataFrame
   * @param k 聚类数量
   * @return 带标签的dataframe
   */
  def clusterAnalysis(featureDF:DataFrame,k:Int=3):DataFrame={
    val assembler=new VectorAssembler()
      .setInputCols(Array("tempo","chroma_mean"))
      .setOutputCol("features")

    val featureVecDF=assembler.transform(featureDF)

    //训练KMeans
    val KMeans=new KMeans()
      .setK(k)
      .setSeed(12345)
      .setFeaturesCol("features")
      .setPredictionCol("cluster_id")

    val model=KMeans.fit(featureVecDF)

    //
    println("聚类中心:")
    model.clusterCenters.foreach(center=>
      println(s"cluster center:$center")
    )
    model.transform(featureVecDF)
      .drop("features")
  }


  private def parseFeatures(featureStr:String):(Int,Double,Array[Double],Double,Double)={
    //
    val sampleRate="""采样率:(\d+)Hz""".r.findFirstMatchIn(featureStr).get.group(1).toInt
    //解析节奏
    val tempo="""节奏:(\d+)Hz""".r.findFirstMatchIn(featureStr).get.group(1).toDouble
    //解析MFCC均值
    val mfccStr="""MFCC均值(13维):\[([^]]+)\]""".r.findFirstMatchIn(featureStr).get.group(1)
    val mfcc=mfccStr.split(",").map(_.toDouble)
    //解析图谱均值
    val spectrogramMean="""梅尔图谱均值:(\d+\.\d+)""".r.findFirstMatchIn(featureStr)
      .get.group(1).toDouble
    //解析音高均值
    val chromaMean="""音高分不均质:(\d+\.\d+)""".r.findFirstMatchIn(featureStr)
      .get.group(1).toDouble
    (sampleRate,tempo,mfcc,spectrogramMean,chromaMean)



  }
  /**
   * 关闭SparkSession
   */
  def stopSpark():Unit={
    spark.stop()
  }
}
