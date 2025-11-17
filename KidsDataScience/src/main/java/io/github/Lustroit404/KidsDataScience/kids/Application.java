package io.github.Lustroit404.KidsDataScience.kids;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;

@SpringBootApplication(exclude=DataSourceAutoConfiguration.class,
scanBasePackages = "io.github.Lustroit404.KidsDataScience")
public class Application {
    public static void main(String[] args) {
        SpringApplication.run(Application.class, args);
        System.out.println("小朋友的数据科学平台启动成功，访问：https://localhost:10275");
    }
}
