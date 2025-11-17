package io.github.Lustroit404.KidsDataScience.kids;
import io.github.lustroit404.KidsDataScience.Analyze.*;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.springframework.boot.autoconfigure.couchbase.CouchbaseProperties;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.multipart.MultipartFile;
import java.io.File;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

@RestController
@RequestMapping("/api")
public class ApiController {
    private static final String TEMP_DIR=System.getProperty("java.io.tmpDir")
            +File.separator+"kids_data_science/api";
    static{
        new File(TEMP_DIR).mkdirs();
    }

    //音频分析接口
    @PostMapping("/analyze/audio")
    public Map<String,Object> audioAnalysis(
            @RequestParam("audioFiles")
            MultipartFile[] audioFiles,
            @RequestParam(value="clusterK",defaultValue = "3") int clusterK
    )throws IOException
    {
        String dir=TEMP_DIR+"/audio";
        new File(dir).mkdirs();
        for(MultipartFile file:audioFiles){
            File dest=new File(dir+"/"+file.getOriginalFilename());
            file.transferTo(dest);
            dest.deleteOnExit();
        }
        Dataset<Row> audioDF=AudioAnalysisUtil.batchExtractFeatures(dir);
        Dataset<Row> statDF=AudioAnalysisUtil.statAnalysis(audioDF);
        Dataset<Row> clusterDF=AudioAnalysisUtil.clusterAnalysis(audioDF,clusterK);
        List<Map<String,Object>> statList=statDF.collectAsList().stream()

                .map(
                        row ->
                                JavaScalaConverterUtil.toJavaMap(row
                                        .getValuesMap(JavaScalaConverterUtil.toScalaSeq(statDF.columns())))
                )
                .collect(Collectors.toList());
        return Map.of(
                "code",200,
                "msg","音频分析成功",
                "statistic",statList,
                "cluster",clusterDF.collectAsList().stream()
                        .map(row->
                                JavaScalaConverterUtil.toJavaMap(row
                                        .getValuesMap(JavaScalaConverterUtil.toScalaSeq(new String[]{
                                                "audio_name","tempo","chroma_mean","cluster_id"
                                        })))
                                )
                        .collect(Collectors.toList())
        );
    }
    //文档分析接口
    @PostMapping("/analyze/doc")
    public Map<String,Object> docAnalysis(
            @RequestParam("docFiles")
            MultipartFile[] docFiles,
            @RequestParam(value="clusterK",defaultValue = "3") int clusterK
    )throws IOException
    {
        String dir=TEMP_DIR+"/doc";
        new File(dir).mkdirs();
        for(MultipartFile file:docFiles){
            File dest=new File(dir+"/"+file.getOriginalFilename());
            file.transferTo(dest);
            dest.deleteOnExit();
        }
        Dataset<Row> docDF=DocumentAnalysisUtil.batchExtractDocFeatures(dir);
        double avgSentiment=(double)docDF.select(org.apache.spark.sql.functions.avg(
                docDF.col("sentiment_score")
        )).first().get(0);
        return Map.of(
                "code",200,
                "msg","文档分析成功",
                "total",docDF.count(),
                "cluster",DocumentAnalysisUtil.docClusterAnalysis(docDF,clusterK).collectAsList().stream()
                        .map(row->
                                JavaScalaConverterUtil.toJavaMap(row
                                        .getValuesMap(JavaScalaConverterUtil.toScalaSeq(new String[]{
                                                "doc_name","key_words","sentiment_score","doc_cluster_id"
                                        })))
                        )
                        .collect(Collectors.toList())
        );
    }
    //图片分析接口
    @PostMapping("/analyze/image")
    public Map<String,Object> imageAnalysis(
            @RequestParam("imageFiles")
            MultipartFile[] imageFiles,
            @RequestParam(defaultValue = "2") int clusterK
    )throws IOException{
        String dir=TEMP_DIR+"/doc";
        new File(dir).mkdirs();
        for(MultipartFile file:imageFiles){
            File dest=new File(dir+"/"+file.getOriginalFilename());
            file.transferTo(dest);
            dest.deleteOnExit();
        }

        Dataset<Row> imageDF=ImageAnalysisUtil.loadImages(dir);
        Dataset<Row> clusterDF=ImageAnalysisUtil.imageClusterAnalysis(imageDF,clusterK);

        return Map.of(
                "code",200,
                "msg","图片分析成功",
                "total",imageDF.count(),
                "cluster",clusterDF.collectAsList().stream()
                        .map(row->
                                     JavaScalaConverterUtil.toJavaMap(row.getValuesMap(
                                             JavaScalaConverterUtil.toScalaSeq(new String[]{
                                                     "image_path","height","width","image_cluster_id"
                                             })
                                     ))
                        )
                        .collect(Collectors.toList())
        );
    }

    //数据源查询接口
    @PostMapping("/query")
    public Map<String,Object> dataQuery(
            @RequestParam("dataSource") String dataSource,
            @RequestParam("sql") String sql
    ){
        try{
            Dataset<Row> resultDF;
            String[] columns;
            switch(dataSource){
                case "mysql"->
                {
                    scala.Tuple2<Dataset<Row>,String[]> mysqlResult=MySQLAnalysisUtil.executeMySQLSQL(sql);
                    resultDF=mysqlResult._1();
                    columns=mysqlResult._2();
                }
                case "spark"->{
                    scala.Tuple2<Dataset<Row>,String[]> sparkResult=SparkWarehouseUtils.executeSparkSQL(sql);
                    resultDF=sparkResult._1();
                    columns=sparkResult._2();
                }
                default -> throw new RuntimeException("不支持的数据源");
            }
            List<Map<String,Object>> resultList=resultDF.collectAsList().stream()
                    .map(
                            row->
                                    JavaScalaConverterUtil.toJavaMap(row
                                            .getValuesMap(JavaScalaConverterUtil
                                                    .toScalaSeq(columns)))
                    )
                    .collect(Collectors.toList());
            return Map.of("code",200,
                    "msg","查询成功",
                    "columns",columns,
                    "data",resultList,
                    "total",resultList.size());
        }catch(Exception e){
            return Map.of(
                    "code",500,
                    "msg","查询失败"+e.getMessage()
            );
        }
    }
}
