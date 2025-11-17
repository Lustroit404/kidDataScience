package io.github.Lustroit404.KidsDataScience.kids;

import io.github.lustroit404.KidsDataScience.Analyze.MySQLAnalysisUtil;
import io.github.lustroit404.KidsDataScience.Analyze.SparkWarehouseUtils;

import org.apache.spark.sql.Row;
import org.apache.spark.sql.Dataset;

import org.springframework.ui.Model;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

@Controller
@RequestMapping("/interactive")
public class InterActiveController {
    //进入交互式页面，加载表结构
    @GetMapping
    public String interactive(Model model){
        try{
            //加载SQL表
            scala.collection.immutable.Map<String,String[]> scalaMysqlTables=
                    MySQLAnalysisUtil.getMySQLTables();
            java.util.Map<String,String[]> mysqlTables=JavaScalaConverterUtil.toJavaMapArray(scalaMysqlTables);
            model.addAttribute("mysqlTables",mysqlTables);
            //加载Spark的数仓视图
            scala.collection.immutable.Map<String,String[]> scalaSparkViews=
                    SparkWarehouseUtils.getSparkViews();
            java.util.Map<String,String[]> sparkViews=JavaScalaConverterUtil.toJavaMapArray(scalaSparkViews);
            model.addAttribute("sparkViews",sparkViews);
        }
        catch(Exception e){
            model.addAttribute("sqlMsg","加载表结构失败:"+
                    e.getMessage());
        }
        return "InterActionAnalyze";
    }
    //执行SQL查询
    @PostMapping("/query")
    public String executeSQL(
            @RequestParam("dataSource") String dataSource,
            @RequestParam("sql") String sql,
            Model model
    ){
        try{
            Dataset<Row> resultDF;
            String[] columns;
            switch (dataSource){
                case "mysql"-> {
                    scala.Tuple2<Dataset<Row>,String[]> mysqlResult=MySQLAnalysisUtil.executeMySQLSQL(sql);
                    resultDF=mysqlResult._1();
                    columns=mysqlResult._2();
                }
                case "spark"-> {
                    scala.Tuple2<Dataset<Row>,String[]> sparkResult=SparkWarehouseUtils.executeSparkSQL(sql);
                    resultDF=sparkResult._1();
                    columns=sparkResult._2();
                }
                default -> throw new RuntimeException("不支持的数据源");
            };
            List<Map<String,Object>> sqlResult=resultDF.collectAsList().stream().map(
                    row->
                            JavaScalaConverterUtil.toJavaMap(
                                    row.getValuesMap(JavaScalaConverterUtil.toScalaSeq(columns)))
                            ).collect(Collectors.toList());
            model.addAttribute("dataSource",dataSource);
            model.addAttribute("sql",sql);
            model.addAttribute("sqlColumns",columns);
            model.addAttribute("sqlResult",sqlResult);
            model.addAttribute("sqlMsg","查询成功，共 "+sqlResult.size()+" 条数据");

        }catch (Exception e){
            model.addAttribute("dataSource",dataSource);
            model.addAttribute("sql",sql);
            model.addAttribute("sqlMsg",""+e.getMessage());
        }
        return "InterActionAnalyze";
    }

    //关闭Spark资源
    @GetMapping("/close")
    public String closeAll(Model model){
        MySQLAnalysisUtil.closeSpark();
        SparkWarehouseUtils.closeSpark();
        model.addAttribute("sqlMsg","所有分析模块已关闭");
        return "InterActionAnalyze";
    }
}
