[[lszhe/git-demo](https://developer.aliyun.com/article/999131)](https://developer.aliyun.com/article/999131)
### 使用Flink - 读取 Parquet 文件 By Scala / Java
1. 引入依赖
```xml
<dependency>
<groupId>org.apache.parquet</groupId>
<artifactId>parquet-avro</artifactId>
<version>1.10.0</version>
</dependency>
<dependency>
<groupId>org.apache.flink</groupId>
<artifactId>flink-parquet_2.12</artifactId>
<version>1.9.0</version>
</dependency>
```

2. java读取
```java
import org.apache.flink.api.common.functions.FilterFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.formats.parquet.ParquetRowInputFormat;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.types.Row;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.schema.MessageType;

public class ReadParquetByJava {
    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        String path = "./test.parquet";
        Configuration configuration = new org.apache.hadoop.conf.Configuration(true);
        FileSystem hdfs = org.apache.hadoop.fs.FileSystem.get(configuration);
        ParquetMetadata parquetFileReader = ParquetFileReader.readFooter(configuration, new org.apache.hadoop.fs.Path(path));
        MessageType schema = parquetFileReader.getFileMetaData().getSchema();
        System.out.println("-----Schema-----");
        System.out.println(schema);
        env.readFile(new ParquetRowInputFormat(new org.apache.flink.core.fs.Path(path), schema), path)
                .setParallelism(1)
                .map(new MapFunction<Row, String>() {
                    @Override
                    public String map(Row row) throws Exception {
                        try {
                            String source = String.valueOf(row.getField(1));
                            String flag = String.valueOf(row.getField(35));
                            return source + "\t" + flag;
                        } catch (Exception e) {
                            e.printStackTrace();
                            return null;
                        }
                    }
                }).print();
        env.execute("ReadParquetByJava");
    }
}
```
Flink官方文档读取
https://nightlies.apache.org/flink/flink-docs-release-1.17/docs/connectors/datastream/formats/parquet/
中文文档https://www.bookstack.cn/read/flink-1.15-zh/ab2f19a0879d6239.md

### 使用datastream


### 使用ParquetReader
使用parquet-avro读和写
https://zhuanlan.zhihu.com/p/380416642
[写和读Parquet文件Write and Read Parquet File in Java, Query with Filter and Specify Projections](https://www.programmersought.com/article/1209765912/)
需要配置环境变量HADOOP_HOME，详见https://blog.csdn.net/whs0329/article/details/121878162

简洁版可以看https://blog.csdn.net/baidu_32377671/article/details/117253718

### 工具intellij-avro-parquet-plugin
https://github.com/benwatson528/intellij-avro-parquet-plugin/releases