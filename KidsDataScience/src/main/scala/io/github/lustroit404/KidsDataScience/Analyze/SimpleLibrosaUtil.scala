package io.github.lustroit404.KidsDataScience.Analyze

import java.io.{BufferedReader,InputStreamReader}
object SimpleLibrosaUtil {
  /**
   * 调取Python Librosa。。。
   */
  def extractAudioFeatures(audioPath:String):String={
    try{
      //内部加入python
      val pythonCmd=
        s"""python -c "
           |import librosa
           |import numpy as np
           |
           |#加载音频文件
           |y,sr = librosa.load('',sr=None)
           |#提取核心特征
           |
           |mfcc=librosa.feature.mfcc(y=y,sr=sr,n_mfcc=13).mean(axis=1)
           |tempo,_=librosa.beat.beat_trac(y=y,sr=sr)#提取节奏
           |
           |spectrogram=librosa.feature.melspectrogram(y=y,sr=sr).mean()
           |
           |chroma=librosa.feature.chroma_stft(y=y,sr=sr).mean()
           |
           |print("音频特征提取结果:")
           |
           |print(f'采样率:{sr} Hz|节奏:{tempo:,1f} bpm')
           |
           |print(f'MFCC均值(13维):'{np.round(mfcc,2)})
           |print(f'梅尔图谱均值:{spectrogram:.1f}|音高分布均值:{chroma:.3f}')
           |""".stripMargin

      //执行Python命令，使用Java io捕获输出并避免scala source依赖
      val process=Runtime.getRuntime.exec(pythonCmd)
      val outputReader=new BufferedReader(new InputStreamReader(
        process.getInputStream,"UTF-8"
      ))
      val errorReader=new BufferedReader(new InputStreamReader(
        process.getErrorStream,"UTF-8"
      ))
      //读取输出内容
      val output = new StringBuilder()
      var line:String=null
      while ({line=outputReader.readLine();line!=null}){
        output.append(line).append("\n")
      }
      //读取报错
      val error=new StringBuilder()
      while ({line=errorReader.readLine();line!=null}){
        error.append(line).append("\n")
      }
      process.waitFor()
      outputReader.close()
      errorReader.close()
      //处理结果：有错返回报错，反之返回特征
      if (error.nonEmpty) s"Python执行错误:${error.toString()}"
      else output.toString()
    }catch{
      case e:Exception=>s"特征提取失败:${e.getMessage}"
    }
  }
}
