package io.github.Lustroit404.KidsDataScience.kids;

import scala.collection.JavaConverters;
import scala.collection.Seq;
import java.util.List;
import scala.collection.immutable.Map;

import java.util.HashMap;
import java.util.stream.Collectors;

/**
 * Java和Scala集合工具转换
 */
public class JavaScalaConverterUtil {

    public static Seq<String> toScalaSeq(String[] javaArray){
        return JavaConverters.asScalaIteratorConverter(java.util
                .Arrays
                .asList(javaArray)
                .iterator())
                .asScala()
                .toSeq();
    }
    //scala map to java Map
    public static java.util.Map<String,Object> toJavaMap(Map<String,Object> scalaMap){
        return JavaConverters.mapAsJavaMapConverter(scalaMap).asJava();

    }

    public static java.util.Map<String,String[]> toJavaMapArray(scala.collection.immutable
                                                                        .Map<String,String[]> scalaMap){

        java.util.Map<String,String[]> javaMap=new java.util.HashMap<>();

        //遍历ScalaMap
        scala.collection.Iterator<scala.Tuple2<String,String[]>> iterator=
                scalaMap.iterator();
        while (iterator.hasNext()){
            scala.Tuple2<String,String[]> tuple=iterator.next();
            javaMap.put(tuple._1(), tuple._2());
        }
        return javaMap;

    }


    public static List<java.util.Map<String,Object>> toJavaMapList(List<Map<String,Object>> scalaMapList){
        return scalaMapList.stream()
                .map(JavaScalaConverterUtil::toJavaMap)
                .collect(Collectors.toList());
    }

}
