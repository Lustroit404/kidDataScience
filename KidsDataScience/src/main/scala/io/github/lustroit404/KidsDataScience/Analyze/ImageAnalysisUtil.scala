package io.github.lustroit404.KidsDataScience.Analyze

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.ml.feature.{StandardScaler, VectorAssembler}
import org.apache.spark.ml.clustering.KMeans
import org.apache.spark.ml.classification.RandomForestClassifier
import org.apache.spark.ml.evaluation.MulticlassClassificationEvaluator
import org.apache.spark.ml.{Pipeline, PipelineModel}
import org.apache.spark.ml.image.ImageSchema
import org.apache.spark.ml.linalg.Vectors

import scala.collection.mutable.ArrayBuffer
import java.io.File
import scala.collection.mutable

object ImageAnalysisUtil {
  val spark:SparkSession=SparkSession.builder()
    .master("local[*]").appName("ImageAnalyze").getOrCreate()
  import spark.implicits._
  /**
   * 批量加载图片，生成DataFrame
   * imageDir:图片文件夹路径
   * @return 包含图片信息的dataframe
   * (包含路径，高度，宽度，通道数，像素特征)
   */
  def loadImages(imageDir:String):DataFrame={
    /**
     * 读取图片，生成原始dataframe
     */
    //检查文件夹是否存在

    val dir=new File(imageDir)
    if (!dir.exists() || !dir.isDirectory){
      throw new RuntimeException(s"不存在的路径:$imageDir")
    }
    //读取图片
    val rawImageDF=spark.read
      .format("image")
      .option("recursiveFileLookUp","true")
      .load(imageDir)
      .withColumn("image_path",input_file_name()) //添加路径列

    //提取图片源数据
    val extractImageInfoUDF=udf((imageRow:org.apache.spark.sql.Row)=> {
      val height = imageRow.getAs[Int]("height")
      val width = imageRow.getAs[Int]("width")
      val nChannels = imageRow.getAs[Int]("nChannels")
      val pixels = imageRow.getAs[Array[Byte]]("data").map(_.toDouble)
      (height, width, nChannels, pixels)
    })
    //执行udf
    val imageFeatureDF=rawImageDF
      .withColumn("image_info",extractImageInfoUDF(col("image")))
      .withColumn("height",col("image_info._1"))
      .withColumn("width",col("image_info._2"))
      .withColumn("nChannels",col("image_info._3"))
      .withColumn("pixels",col("image_info._4"))
      .drop("image_info")
      .select("image_path","height","width","nChannels","pixels")

    //转换成向量
    val assembler=new VectorAssembler()
      .setInputCols(Array("pixels"))
      .setOutputCol("raw_features")

    assembler.transform(imageFeatureDF)


  }
  /**
   * 图片聚类分析
   */
  def imageClusterAnalysis(imageDF:DataFrame,k:Int=2):DataFrame={
    val scaler=new StandardScaler()
      .setInputCol("raw_features")
      .setOutputCol("features")
      .setWithStd(true)
      .setWithMean(false)
    val kmeans=new KMeans()
      .setK(k)
      .setSeed(12345)
      .setFeaturesCol("features")
      .setPredictionCol("image_cluster_id")
    val pipeline=new Pipeline()
      .setStages(Array(scaler,kmeans))
    val model=pipeline.fit(imageDF)
    model.transform(imageDF)
      .select("image_path","height","width","image_cluster_id")
  }

  /**
   * 图片分类训练
   */
  def trainImageClassifier(trainDF:DataFrame):PipelineModel={
    val scaler=new StandardScaler()
      .setInputCol("raw_features")
      .setOutputCol("features")
      .setWithStd(true)
      .setWithMean(false)

    val rf=new RandomForestClassifier()
      .setLabelCol("label")
      .setFeaturesCol("features")
      .setNumTrees(10)

    val pipeline=new Pipeline()
      .setStages(Array(scaler,rf))

    pipeline.fit(trainDF)
  }
  /**
   * 图片分类预测
   */
  def predictImageClass(model:PipelineModel,testDF:DataFrame):DataFrame={
    val predictions=model.transform(testDF)

    val evaluator=new MulticlassClassificationEvaluator()
      .setLabelCol("label")
      .setPredictionCol("prediction")
      .setMetricName("accuracy")

    val accuracy=evaluator.evaluate(predictions)
    println(s"图片分类准确率:${accuracy}")
    predictions.select("image_path","prediction","probability")
  }
  /**
   * 图片轮廓提取
   */
  def addContourFeatures(imgDF:DataFrame):DataFrame={
    //udf:解析字节数据
    val extractContourUDF=udf((data:Array[Byte],width:Int,height:Int)=>
      {
        //转灰度图
        val grayPixels=new Array[Int](width*height)
        var idx=0
        for(i<-0 until data.length by 3){
          val b=data(i)&0xFF
          val g=data(i+1)&0xFF
          val r=data(i+2)&0xFF
          grayPixels(idx)=(r+g+b)/3 //灰度值
          idx+=1
        }

        //阈值分割
        val threshold=128
        val binaryPixels=grayPixels.map(p=>
        if (p>threshold) 255 else 0)

        //轮廓检测，基于连通域分析
        val visited=Array.fill(width*height)(false)
        var contourCount=0
        var maxContourArea=0

        //遍历像素，寻找连通域
        for (y<-0 until height;x<-0 until width){
          val pixelIdx=y*width+x
          if (binaryPixels(pixelIdx)==255 && !visited(pixelIdx)){
            val queue=new mutable.Queue[(Int,Int)]()
            queue.enqueue((x,y))
            visited(pixelIdx)=true
            var area=0

            while(queue.nonEmpty){
              val (px,py)=queue.dequeue()
              area+=1

              //上下左右四个方向
              val directions=Array((-1,0),(1,0),(0,-1),(0,1))
              for((dx,dy)<- directions){
                val nx=px+dx
                val ny=py+dy
                if(nx>=0&&nx<width&&ny>=0&&ny<height){
                  val nIdx=ny*width+nx
                  if(binaryPixels(nIdx)==255&& !visited(nIdx)){
                    visited(nIdx)=true
                    queue.enqueue((nx,ny))
                  }
                }
              }
            }

            //更新轮廓数量和最大面积
            contourCount+=1
            if (area>maxContourArea)
              maxContourArea=area
          }
        }
        (contourCount,maxContourArea)
      }
    )

    //新增轮廓特征列
    imgDF.withColumn("contour_features",
      extractContourUDF(col("data"),col("width"),
        col("height")
      ))
      .select(
        col("*"),
        //轮廓数量
        col("contour_features._1").alias("contour_count"),
        col("contour_features._2").alias("max_contour_area")
      )

  }

  //关闭Spark
  def closeSpark():Unit={
    spark.stop()
  }
}
