package io.github.Lustroit404.KidsDataScience.kids;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.springframework.web.bind.annotation.GetMapping;
import org.apache.commons.io.FileUtils;
import org.apache.commons.text.StringEscapeUtils;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.multipart.MultipartFile;
import io.github.lustroit404.KidsDataScience.Analyze.*;
import org.apache.spark.sql.functions;
import java.io.File;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

@Controller
public class MultiModuleController {
    //临时文件储存路径
    private static final String TEMP_DIR=System
            .getProperty("java.io.tmpDir")+File.separator
            +"kids_data_science";
    //初始化临时目录
    static {
        File dir=new File(TEMP_DIR);
        if(!dir.exists())
            dir.mkdirs();
    }
    //首页跳转
    @GetMapping("/")
    public String index(){
        return "upload";
    }

    /**
     * 音频分析:DataFrame->Dataset<Row>(MD笑死了(乐死)
     * Java的强类型直接不支持DataFrame了)
     */
    @PostMapping("/analyze/audio")
    public String audioAnalysis(
            @RequestParam("audioFiles")
            MultipartFile[] audioFiles,
            @RequestParam(value="clusterK",defaultValue = "3") int k,
            Model model
    ){
        try{
            //保存文件逻辑(不变)
            String audioDir=TEMP_DIR+File.separator+"audio";
            File audioDirFile=new File(audioDir);
            if (!audioDirFile.exists())
                audioDirFile.mkdirs();
            for (MultipartFile file:audioFiles){
                String fileName=file.getOriginalFilename();
                if (fileName!=null && fileName
                        .matches(".*\\.(mp3|wav|m4a|flac)")){
                    File dest=new File(audioDir+File.separator+fileName);
                    file.transferTo(dest);
                    dest.deleteOnExit();
                }
            }
            Dataset<Row> audioDF=AudioAnalysisUtil.batchExtractFeatures(audioDir);
            Dataset<Row> statDF=AudioAnalysisUtil.statAnalysis(audioDF);
            Dataset<Row> clusterDF=AudioAnalysisUtil.clusterAnalysis(audioDF,k);

            //数据转换
            List<Map<String,Object>> statList=statDF
                    .collectAsList()
                    .stream()
                    .map(row->
                            row.getValuesMap(JavaScalaConverterUtil.toScalaSeq(
                                    statDF.columns()
                                    )
                            ))
                    .map(JavaScalaConverterUtil::toJavaMap)
                    .collect(Collectors.toList());
            List<java.util.Map<String,Object>> clusterList=clusterDF.collectAsList()
                    .stream()
                    .map(row->
                            row.getValuesMap(JavaScalaConverterUtil.toScalaSeq(new String[]{
                                    "audio_name","tempo","chroma_mean","cluster_id"
                            }))
                            )
                    .map(JavaScalaConverterUtil::toJavaMap)
                    .collect(Collectors.toList());
            model.addAttribute("totalAudio",audioDF.count());
            model.addAttribute("audioStat",statList);
            model.addAttribute("audioCluster",clusterList);
            model.addAttribute("msg","音频分析完成，共处理"+
                    audioDF.count()
                    +"个文件");
        }catch (IOException e){
            model.addAttribute("msg","音频上传失败"+e.getMessage());
        }catch (Exception e){
            model.addAttribute("msg","音频分析失败,"+e.getMessage());
        }finally{
            AudioAnalysisUtil.stopSpark();
        }
        return "Analyze";

    }

    @PostMapping("/analyze/doc")
    public String docAnalysis(
            @RequestParam("docFiles")
            MultipartFile[] docFiles,
            @RequestParam(value="clusterK",defaultValue = "2") int k,
            Model model
    ){
        try{
            String docDir=TEMP_DIR+File.separator+"doc";
            File docDirFile=new File(docDir);
            if (!docDirFile.exists())
                docDirFile.mkdirs();
            for (MultipartFile file:docFiles){
                String fileName=file.getOriginalFilename();
                if (fileName!=null && (fileName
                        .endsWith(".txt")||fileName.endsWith(".md"))){
                    File dest=new File(docDir+File.separator+fileName);
                    file.transferTo(dest);
                    dest.deleteOnExit();
                }
            }

            Dataset<Row> docDF=DocumentAnalysisUtil.batchExtractDocFeatures(docDir);
            Dataset<Row> statDF=DocumentAnalysisUtil.docStatAnalysis(docDF);
            Dataset<Row> clusterDF=DocumentAnalysisUtil.docClusterAnalysis(docDF,k);

            //docStat被javaMap转换了
            List<Map<String,Object>> statList=statDF
                    .collectAsList()
                    .stream()
                    .map(row->
                            row.getValuesMap(JavaScalaConverterUtil.toScalaSeq(
                                            statDF.columns()
                                    )
                            ))
                    .map(JavaScalaConverterUtil::toJavaMap)
                    .collect(Collectors.toList());
            List<java.util.Map<String,Object>> clusterList=clusterDF.collectAsList()
                    .stream()
                    .map(row->
                            row.getValuesMap(JavaScalaConverterUtil.toScalaSeq(new String[]{
                                    "doc_name","key_words","sentiment_score","cluster_id"
                            }))
                    )
                    .map(JavaScalaConverterUtil::toJavaMap)
                    .collect(Collectors.toList());
            double avgSentiment=(double)docDF.select(functions.avg(docDF.col("sentiment_score"))).first().get(0);

            model.addAttribute("totalAudio",docDF.count());
            model.addAttribute("docStat",statList);
            model.addAttribute("docCluster",clusterList);
            model.addAttribute("avgSentiment",avgSentiment);
            model.addAttribute("msg","文档分析完成，共处理"+
                    docDF.count()
                    +"个文件");

        }
        catch(IOException e){
            model.addAttribute("msg","文档上传失败"+e.getMessage());
        }
        catch(Exception e){
            model.addAttribute("msg","文档分析失败"+e.getMessage());
        }
        DocumentAnalysisUtil.closeSpark();
        return "Analyze";
    }

    @PostMapping("/analyze/image")
    public String imageAnalysis(
            @RequestParam("imageFiles")
            MultipartFile[] imageFiles,
            @RequestParam(value="clusterK",defaultValue = "2") int k,
            Model model
    ){
        try{
            String imageDir=TEMP_DIR+File.separator+"image";
            File imageDirFile=new File(imageDir);
            if (!imageDirFile.exists())
                imageDirFile.mkdirs();
            for (MultipartFile file:imageFiles){
                String fileName=file.getOriginalFilename();
                if (fileName!=null && (fileName
                        .endsWith(".jpg")||fileName.endsWith(".png"))){
                    File dest=new File(imageDir+File.separator+fileName);
                    file.transferTo(dest);
                    dest.deleteOnExit();
                }
            }
            Dataset<Row> imageDF=ImageAnalysisUtil.loadImages(imageDir);

            Dataset<Row> clusterDF=ImageAnalysisUtil.imageClusterAnalysis(imageDF,k);
            List<java.util.Map<String,Object>> imageCluster=clusterDF.collectAsList()
                    .stream()
                    .map(row->
                            row.getValuesMap(JavaScalaConverterUtil.toScalaSeq(new String[]{
                                    "image_path","height","width","image_cluster_id"
                            }))
                    )
                    .map(JavaScalaConverterUtil::toJavaMap)
                    .collect(Collectors.toList());

            model.addAttribute("totalImage",imageDF.count());
            model.addAttribute("imageCluster",imageCluster);
            model.addAttribute("msg","图片分析完成，共处理"+imageDF.count()+"个文件");
        }
        catch(IOException e){
            model.addAttribute("msg","图片上传失败"+e.getMessage());
        }catch(Exception e){
            model.addAttribute("msg","图片分析失败"+e.getMessage());
        }
        return "Analyze";
    }

    @GetMapping("/interactive")
    public String interactive(){
        return "InterActionAnalyze";
    }

}
