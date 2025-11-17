package io.github.lustroit404.KidsDataScience.Analyze
import com.hankcs.hanlp.HanLP
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import com.hankcs.hanlp.seg.common.Term
import com.hankcs.hanlp.tokenizer.StandardTokenizer
import com.hankcs.hanlp.dictionary.CustomDictionary

import scala.collection.mutable
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.ml.feature.{CountVectorizer, IDF, VectorAssembler}
import org.apache.spark.ml.clustering.KMeans
import org.wltea.analyzer.core.{IKSegmenter, Lexeme}

import java.io.StringReader
import scala.collection.mutable.ArrayBuffer
import org.apache.commons.io.FileUtils

import scala.io.Source
import java.io.File
import java.nio.charset.StandardCharsets
object DocumentAnalysisUtil {
  val spark:SparkSession=SparkSession.builder()
    .master("local[*]").appName("docAnalyze").getOrCreate()
  private val stopWords:Set[String]=loadStopWords()
  val positiveWords=Set("好","牛批","厉害","棒","漂亮","能干")
  val negativeWords=Set("烂","差","垃圾","辣鸡",
  "糟糕","完犊子","恶心","吐了","")
  val neutralWords=Set("绝绝子","鸡你太美","永远的神","yyds","电摇")
  //加载停用词
  private def loadStopWords():Set[String]={
    val source=Source.fromInputStream(
      getClass.getClassLoader.getResourceAsStream("stopWords_all.txt"),
      StandardCharsets.UTF_8.name()
    )
    try{
      source.getLines()
        .map(_.trim)
        .filter(line=>line.nonEmpty && !line.startsWith("//"))
        .flatMap(line=>line.replace("\"","").split(",").map(_.trim))
        .toSet
    }finally{
      source.close()
    }
  }
  /**
   * 遍历所有TXT和md文档
   *
   */
  def batchExtractDocFeatures(docDir:String):DataFrame={
    import spark.implicits._
    val docFiles=new File(docDir).listFiles()
      .filter(file=>file.isFile && (file.getName.endsWith(".txt")|| file.getName.endsWith(".md")))

    //
    val docFeatureList=docFiles.map{
      file=>
        val content=FileUtils.readFileToString(file,"UTF-8")
        val words=segmentWords(content)
        val wordFreq=calculateWordFreq(words)
        val keyWords=extractKeyWords(content)
        val sentimentScore=analyzeSentiment(words)
        (file.getName,content.length,
        keyWords.mkString(","),sentimentScore,wordFreq)
    }
    docFeatureList.toSeq.toDF("doc_name","content_length","keywords",
      "sentiment_score","word_freq")
  }

  /**
   * 中文分词
   */
  private def segmentWords(content:String):Array[String]={
    val segmenter=new IKSegmenter(new StringReader(content),true)
    val words=ArrayBuffer[String]()
    var term:Lexeme=segmenter.next()
    while (term!=null){
      val word=term.getLexemeText()
      //过滤停用词，单字
      if(!stopWords.contains(word) && word.length>1 && word.nonEmpty){
        words+=word
      }
      term=segmenter.next()
    }
    words.toArray
  }
  //计算词频
  private def calculateWordFreq(words:Array[String]):Map[String,Int]={
    words.groupBy(identity)
      .mapValues(_.length)
      .toSeq.sortBy(-_._2)
      .take(10)
      .toMap
  }
  //提取关键词
  private def extractKeyWords(content:String):Array[String]={
    HanLP.extractWords(content,5).toArray.map(_.toString)
  }
  //情感分析
  private def analyzeSentiment(words:Array[String]):Double={
    if (words.isEmpty) return 0.0
    //
    val positiveCount=words.count(positiveWords.contains)
    val negativeCount=words.count(negativeWords.contains)
    val neutralCount=words.count(neutralWords.contains)
    val totalEmotionWords=positiveCount+negativeCount
    if (totalEmotionWords==0){
      0.0
    }else{
      (positiveCount-negativeCount+neutralCount).toDouble/totalEmotionWords
    }
  }
  /**
   * 文档聚类分析
   */
  def docClusterAnalysis(docDF:DataFrame,k:Int=2):DataFrame={
    //词转频特征向量
    val countVectorizer=new CountVectorizer()
      .setInputCol("word_freq")
      .setOutputCol("raw_features")
      .setVocabSize(1000)
      .fit(docDF)
    val tfDf=countVectorizer.transform(docDF)
    val idf=new IDF().setInputCol("raw_features").setOutputCol("features")

    val tfidfDF=idf.fit(tfDf).transform(tfDf)
    val kmeans=new KMeans()
      .setK(k)
      .setSeed(12345)
      .setFeaturesCol("features")
      .setPredictionCol("doc_cluster_id")
    val model=kmeans.fit(tfidfDF)
    model.transform(tfidfDF)
      .select("doc_name","keywords","sentiment_score","doc_cluster_id")
  }
  //文档统计分析
  def docStatAnalysis(docDF:DataFrame):DataFrame={
    docDF.select("content_length","sentiment_score")
      .describe()
      .withColumnRenamed("summary","stat_type")
  }
  def closeSpark():Unit={
    spark.stop()
  }
}
