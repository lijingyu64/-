# 第九版集群完整笔记  

>AUTHOR @ 李景煜

>本文中主节点的hostname是m,从节点是s1 s2 

>root作为用户

> Rocky Linux 10 + JDK 8(BellSoft) + Hadoop 3.4.1 + Hive 4.0.1 + Spark 3.5.6 + HBase 2.6.2 + ZooKeeper 3.8.4 + Flink 2.0.0 


---

## 1. 目录 & 软链
```bash
/opt
├── hadoop-3.4.1
├── apache-hive-4.0.1-bin  → hive
├── apache-zookeeper-3.8.4-bin → zookeeper
├── spark-3.5.6-bin-hadoop3 → spark
├── hbase-2.6.2
└── flink-2.0.0

```
## 2. 环境变量 & jar冲突
>以下是本人的一些环境环境变量使用cat /etc/profile获取，下文不在赘述
```bash
export JAVA_HOME=/usr/lib/jvm/bellsoft-java8.x86_64
export HADOOP_HOME=/opt/hadoop-3.4.1
export HIVE_HOME=/opt/apache-hive-4.0.1-bin
export ZOOKEEPER_HOME=/opt/apache-zookeeper-3.8.4-bin
export SPARK_HOME=/opt/spark-3.5.6-bin-hadoop3
export FLINK_HOME=/opt/flink-2.0.0
export PATH=$PATH:$JAVA_HOME/bin:$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$SPARK_HOME/bin:$HIVE_HOME/bin:$HBASE_HOME/bin:$ZOOKEEPER_HOME/bin:$FLINK_HOME/bin
export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop
export HADOOP_CLASSPATH=$(hadoop classpath)
export HIVE_AUX_JARS_PATH="$HIVE_HOME/lib/*"
```
###
| 冲突 JAR 包名              | 说明                                      |
| ---------------------- | ------------------------------------------------------------------------------------------- |
| `slf4j-reload4j-*.jar` | Spark/Hive 也会用，HBase自带的可能版本不同  	         |
| `reload4j-*.jar`       | 同上                                        		 |
| `log4j-*.jar`          | Hadoop 和 HBase可能版本不一致                     |
| `guava-*.jar`          | Hadoop 和 HBase 的Guava 版本差异大               |
| `protobuf-java-*.jar`  | HBase 2.x 与 Hadoop 3.x 的 protobuf版本不兼容         |

## 3. Hadoop
### 3.1 需要先创建的文件夹
```bash
mkdir -p /data/hadoop/tmp  
mkdir -p /data/hadoop/hdfs/name
mkdir -p /data/hadoop/hdfs/data
mkdir -p /data/hadoop/yarn/local
mkdir -p /data/tmp/logs
```
### 3.2 安装jdk
Rocky Linux 10使用dnf包管理器，自动换最优源，无需自己解决
```bash
sudo yum localinstall -y https://download.bell-sw.com/java/8u462+11/bellsoft-jdk8u462+11-linux-amd64.rpm
```
查看jdk安装位置
```bash
ls -lr /etc/alternatives/java
```
### 3.3 时间同步 & 防火墙
现行大部分发行版已经使用chrony代替ntp作为时间同步工具了，所以不需要解决这个问题
```bash
dnf install -y chrony
systemctl enable chronyd
systemctl start chronyd
```
关闭防火墙
```bash
systemctl stop firewalld
systemctl disable firewalld
```
### 3.4 编辑/etc/hosts
```bash
192.168.x.x  m
192.168.x.x  s1
192.168.x.x  s2
```
### 3.5 下载Hadoop
```bash
wget https://mirrors.tuna.tsinghua.edu.cn/apache/hadoop/common/hadoop-3.4.1/hadoop-3.4.1.tar.gz
tar -zxvf hadoop-3.4.1.tar.gz -C /opt/
```
### 3.6 Hadoop 核心配置
#### 3.6.1 $HADOOP_HOME/etc/hadoop/core-site.xml
```bash
<?xml version="1.0" encoding="UTF-8"?>
<?xml-stylesheet type="text/xsl" href="configuration.xsl"?>

<configuration>
        <property>
                <name>fs.defaultFS</name>
                <value>hdfs://m:8020</value>
        </property>

        <property>
                <name>hadoop.tmp.dir</name>
                <value>/data/hadoop/tmp</value>
        </property>
        <property>
                <name>dfs.namenode.safemode.threshold-pct</name>
                <value>0.0f</value>
        </property>
        <property>
                <name>dfs.namenode.safemode.min.datanodes</name>
                <value>0</value>
        </property>
        <property>
                <name>dfs.namenode.safemode.extension</name>
                <value>0</value>
        </property>
        <property>
                <name>hadoop.proxyuser.root.hosts</name>
                <value>*</value>  <!-- 允许从任意主机发起的请求 -->
        </property>
        <property>
                <name>hadoop.proxyuser.root.groups</name>
                <value>*</value>  <!-- 允许模拟任意组的用户 -->
        </property>
</configuration>
```
#### 3.6.2 $HADOOP_HOME/etc/hadoop/hdfs-site.xml
```bash
<?xml version="1.0" encoding="UTF-8"?>
<?xml-stylesheet type="text/xsl" href="configuration.xsl"?>

<configuration>
    <property>
        <name>dfs.namenode.name.dir</name>
        <value>file:///data/hadoop/hdfs/name</value>
    </property>
    <property>
        <name>dfs.datanode.data.dir</name>
        <value>file:///data/hadoop/hdfs/data</value>
    </property>
    <property>
        <name>dfs.namenode.secondary.http-address</name>
        <value>m:50090</value>
    </property>
    <property>
        <name>dfs.replication</name>
        <value>2</value>
    </property>
</configuration>
```
#### 3.6.3 $HADOOP_HOME/etc/hadoop/mapred-site.xml
```bash
<?xml version="1.0"?>
<?xml-stylesheet type="text/xsl" href="configuration.xsl"?>

<configuration>
    <property>
        <name>mapreduce.framework.name</name>
        <value>yarn</value>
    </property>
    <property>
        <name>mapreduce.jobhistory.address</name>
        <value>m:10020</value>
    </property>
    <property>
        <name>mapreduce.jobhistory.webapp.address</name>
        <value>m:19888</value>
    </property>
    <property>
        <name>yarn.app.mapreduce.am.env</name>
        <value>HADOOP_MAPRED_HOME=/opt/hadoop-3.4.1</value>
    </property>
    <property>
        <name>mapreduce.map.env</name>
        <value>HADOOP_MAPRED_HOME=/opt/hadoop-3.4.1</value>
    </property>
    <property>
        <name>mapreduce.reduce.env</name>
        <value>HADOOP_MAPRED_HOME=/opt/hadoop-3.4.1</value>
    </property>
</configuration>
```
#### 3.6.4 $HADOOP_HOME/etc/hadoop/yarn-site.xml
```bash
<?xml version="1.0"?>

<configuration>
        <property>
                <name>yarn.resourcemanager.ha.enabled</name>
                <value>false</value>  <!-- 强制关闭 HA 模式，脚本会直接在当前节点启动 ResourceManager -->
        </property>

        <property>
        <name>yarn.resourcemanager.hostname</name>
        <value>m</value>
    </property>

    <property>
        <name>yarn.resourcemanager.address</name>
        <value>${yarn.resourcemanager.hostname}:8032</value>
    </property>

    <property>
        <name>yarn.resourcemanager.scheduler.address</name>
        <value>${yarn.resourcemanager.hostname}:8030</value>
    </property>

    <property>
        <name>yarn.resourcemanager.webapp.address</name>
        <value>${yarn.resourcemanager.hostname}:8088</value>
    </property>

    <property>
        <name>yarn.resourcemanager.webapp.https.address</name>
        <value>${yarn.resourcemanager.hostname}:8090</value>
    </property>

    <property>
        <name>yarn.resourcemanager.resource-tracker.address</name>
        <value>${yarn.resourcemanager.hostname}:8031</value>
    </property>

    <property>
        <name>yarn.resourcemanager.admin.address</name>
        <value>${yarn.resourcemanager.hostname}:8033</value>
    </property>

    <property>
        <name>yarn.nodemanager.local-dirs</name>
        <value>/data/hadoop/yarn/local</value>
    </property>

    <property>
        <name>yarn.log-aggregation-enable</name>
        <value>true</value>
    </property>

    <property>
        <name>yarn.nodemanager.remote-app-log-dir</name>
        <value>/data/tmp/logs</value>
    </property>

    <property>
        <name>yarn.log.server.url</name>
        <value>http://m:19888/jobhistory/logs/</value>
        <description>URL for job history server</description>
    </property>

    <property>
        <name>yarn.nodemanager.vmem-check-enabled</name>
        <value>true</value>
    </property>

    <property>
        <name>yarn.nodemanager.aux-services</name>
        <value>mapreduce_shuffle</value>
    </property>

    <property>
        <name>yarn.nodemanager.aux-services.mapreduce.shuffle.class</name>
        <value>org.apache.hadoop.mapred.ShuffleHandler</value>
    </property>

    <property>
        <name>yarn.nodemanager.resource.memory-mb</name>
        <value>7168</value>
    </property>

    <property>
        <name>yarn.scheduler.minimum-allocation-mb</name>
        <value>512</value>
    </property>

    <property>
        <name>yarn.scheduler.maximum-allocation-mb</name>
        <value>7168</value>
    </property>

    <property>
        <name>mapreduce.map.memory.mb</name>
        <value>2048</value>
    </property>

    <property>
        <name>mapreduce.reduce.memory.mb</name>
        <value>2048</value>
    </property>

    <property>
        <name>yarn.nodemanager.resource.cpu-vcores</name>
        <value>4</value>
    </property>
</configuration>
```
#### 3.6.5 workers
```bash
s1
s2
```
#### 3.6.6 yarn-env.sh 添加以下内容
```bash
export YARN_OPTS="$HADOOP_OPTS"
export YARN_RESOURCEMANAGER_USER=root
export YARN_NODEMANAGER_USER=root
export JAVA_HOME=/usr/lib/jvm/bellsoft-java8.x86_64
```
#### 3.6.7 hadoop-env.sh 添加以下内容
```bash
export JAVA_HOME=/usr/lib/jvm/bellsoft-java8.x86_64
```
#### 3.6.8 start-dfs.sh & stop-dfs.sh 添加以下内容
```bash
HDFS_DATANODE_USER=root
HDFS_DATANODE_SECURE_DN_USER=root
HDFS_NAMENODE_USER=root
HDFS_SECONDARYNAMENODE_USER=root
```
#### 3.6.9 start-yarn.sh & stop-yarn.sh 添加以下内容
```bash
HDFS_DATANODE_USER=root
HDFS_DATANODE_SECURE_DN_USER=root
HDFS_NAMENODE_USER=root
HDFS_SECONDARYNAMENODE_USER=root
```
### 3.7 测试
```bash
# 1. 创建本地测试文件
echo -e "Hadoop MapReduce WordCount Example\nThis is a test file for Hadoop wordcount program" > /tmp/test.txt

# 2. 创建HDFS用户目录
hadoop fs -mkdir -p /user/root

# 3. 上传测试文件到HDFS
hadoop fs -put /tmp/test.txt /user/root/test.txt

# 4. 确认文件上传成功
hadoop fs -ls /user/root/test.txt

# 5. 清理可能存在的旧输出目录
hadoop fs -rm -r -f /user/root/output >/dev/null 2>&1

# 6. 执行WordCount MapReduce作业
hadoop jar $HADOOP_HOME/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.4.1.jar wordcount /user/root/test.txt /user/root/output

# 7. 查看作业结果
hadoop fs -cat /user/root/output/part-r-00000

```
## 4. Hive

### 4.1 hive-site.xml
```bash
<configuration>
  <!-- 元数据库 -->
  <property>
    <name>javax.jdo.option.ConnectionURL</name>
    <value>jdbc:mariadb://m:3306/hive_metastore?createDatabaseIfNotExist=true&amp;useSSL=false</value>
  </property>
  <property>
    <name>javax.jdo.option.ConnectionDriverName</name>
    <value>org.mariadb.jdbc.Driver</value>
  </property>
  <property>
    <name>javax.jdo.option.ConnectionUserName</name>
    <value>root</value>
  </property>
  <property>
    <name>javax.jdo.option.ConnectionPassword</name>
    <value>1</value>
  </property>

  <!-- 仓库路径 -->
  <property>
    <name>hive.metastore.warehouse.dir</name>
    <value>hdfs://m:8020/user/hive/warehouse</value>
  </property>

  <!-- HiveServer2 -->
  <property>
    <name>hive.server2.thrift.port</name>
    <value>10000</value>
  </property>
  <property>
    <name>hive.server2.thrift.bind.host</name>
    <value>0.0.0.0</value>
  </property>

  <property>
    <name>hive.metastore.schema.verification</name>
    <value>false</value>
  </property>
</configuration>
```
### 4.2 hive-env.sh
```bash
export HIVE_AUX_JARS_PATH="/opt/apache-hive-4.0.1-bin/lib/*"
```
### 4.3 初始化 & 启动脚本
```bash
# 1. 下载 MariaDB JDBC
wget https://repo1.maven.org/maven2/org/mariadb/jdbc/mariadb-java-client/3.3.3/mariadb-java-client-3.3.3.jar -P $HIVE_HOME/lib/

# 2. 建库
mysql -uroot -p1 -e "
CREATE DATABASE hive_metastore;
GRANT ALL ON hive_metastore.* TO 'root'@'%';
FLUSH PRIVILEGES;"

# 3. 初始化 schema
$HIVE_HOME/bin/schematool -initSchema -dbType mysql

# 4. 一键启动脚本 start-hive.sh
#!/bin/bash
HADOOP_LIB="$HADOOP_HOME/share/hadoop/common/lib"
BACKUP_DIR="/tmp/hadoop-lib-backup"
mkdir -p "$BACKUP_DIR"
CONFLICT_JARS=("slf4j-reload4j-1.7.36.jar" "reload4j-1.2.22.jar")
for jar in "${CONFLICT_JARS[@]}"; do
  [ -f "$HADOOP_LIB/$jar" ] && mv "$HADOOP_LIB/$jar" "$BACKUP_DIR/"
done
nohup $HIVE_HOME/bin/hive --service metastore   > $HIVE_HOME/logs/metastore.log  2>&1 &
nohup $HIVE_HOME/bin/hive --service hiveserver2 > $HIVE_HOME/logs/hiveserver2.log 2>&1 &
sleep 30
ps -ef | grep -v grep | grep hiveserver2 && echo "HiveServer2 started OK" || echo "Check $HIVE_HOME/logs/hiveserver2.log"
```
### 4.4 测试
首先启动老熟人hdfs和yarn
>**start-dfs.sh && start-yarn.sh**

然后用之前的脚本启动matedata和server2
>**start-hive.sh**

启动下shell，测试下基础功能
>beeline -u "jdbc:hive2://m:10000" -u root -p
```bash
[root@m ~]# beeline -u "jdbc:hive2://m:10000" -u root -p
Connecting to jdbc:hive2://m:10000/;user=*-
Enter password for jdbc:hive2://m:10000/:
Connected to: Apache Hive (version 4.0.1)
Driver: Hive JDBC (version 2.3.9)
Transaction isolation: TRANSACTION_REPEATABLE_READ
Beeline version 2.3.9 by Apache Hive

0: jdbc:hive2://m:10000/> show databases;
INFO  : Compiling command(queryId=root_20250725231314_af1a233b-24ea-49e3-b10d-31429c33cb8d): show databases
INFO  : Semantic Analysis Completed (retrial = false)
INFO  : Created Hive schema: Schema(fieldSchemas:[FieldSchema(name:database_name, type:string, comment:from deserializer)], properties:null)
INFO  : Completed compiling command(queryId=root_20250725231314_af1a233b-24ea-49e3-b10d-31429c33cb8d); Time taken: 1.476 seconds
INFO  : Concurrency mode is disabled, not creating a lock manager
INFO  : Executing command(queryId=root_20250725231314_af1a233b-24ea-49e3-b10d-31429c33cb8d): show databases
INFO  : Starting task [Stage-0:DDL] in serial mode
INFO  : Completed executing command(queryId=root_20250725231314_af1a233b-24ea-49e3-b10d-31429c33cb8d); Time taken: 0.168 seconds
+-------------+
| database_name |
+-------------+
| default      |
| test_db      |
+-------------+
2 rows selected (2.72 seconds)

0: jdbc:hive2://m:10000/>
```
这里说明hive配置成功
## 5. Spark on yarn
### 5.1 conf/spark-env.sh
```bash
export JAVA_HOME=/usr/lib/jvm/bellsoft-java8.x86_64
export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop
export SPARK_DIST_CLASSPATH=$(hadoop classpath)
export SPARK_EXECUTOR_MEMORY=2g
export SPARK_DRIVER_MEMORY=1g
```
### 5.2 conf/workers
```bash
s1
s2
```
### 5.3 测试
>输入spark-shell进入交互模式
```scala
Setting default log level to "WARN".
To adjust logging level use sc.setLogLevel(newLevel). For SparkR, use setLogLevel(newLevel).
25/07/25 22:39:34 WARN NativeCodeLoader: Unable to load native-hadoop library for your platform... using builtin-java classes where applicable
Spark context Web UI available at http://m:4040
Spark context available as 'sc' (master = local[*], app id = local-1753454375450).
Spark session available as 'spark'.
Welcome to
      ____              __
     / __/__  ___ _____/ /__
    _\ \/ _ \/ _ `/ __/  '_/
   /___/ .__/\_,_/_/ /_/\_\   version 3.5.6
      /_/

Using Scala version 2.12.18 (OpenJDK 64-Bit Server VM, Java 1.8.0_452)
Type in expressions to have them evaluated.
Type :help for more information.

scala>  sc.uiWebUrl
res0: Option[String] = Some(http://m:4040)

scala> import org.apache.spark.sql.functions._
import org.apache.spark.sql.functions._

scala> import org.apache.spark.sql.expressions._
import org.apache.spark.sql.expressions._

scala> import math._
import math._

scala>  import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.SparkSession

scala> val spark = SparkSession.builder().appName("GaussianFormula").getOrCreate()
25/07/25 22:44:04 WARN SparkSession: Using an existing Spark session; only runtime SQL configurations will take effect.
spark: org.apache.spark.sql.SparkSession = org.apache.spark.sql.SparkSession@13785a05

scala> import spark.implicits._
import spark.implicits._

scala> val data = Seq(1.0, 2.0, 3.0, 4.0, 5.0).toDF("value")
data: org.apache.spark.sql.DataFrame = [value: double]

scala> val mu = 3.0  
mu: Double = 3.0

scala> val sigma = 1.0 
sigma: Double = 1.0

scala> def gaussian(x: Double, mu: Double, sigma: Double): Double = {
     |   val denominator = sigma * sqrt(2 * math.Pi)
     |   val exponent = -0.5 * math.pow((x - mu) / sigma, 2)
     |   math.exp(exponent) / denominator
     | }
gaussian: (x: Double, mu: Double, sigma: Double)Double

scala> val gaussianUDF = udf((x: Double) => gaussian(x, mu, sigma))
gaussianUDF: org.apache.spark.sql.expressions.UserDefinedFunction = SparkUserDefinedFunction($Lambda$2668/1104186257@1c93a6b6,DoubleType,List(Some(class[value[0]: double])),Some(class[value[0]: double]),None,false,true)

scala> val result = data.withColumn("density", gaussianUDF(col("value")))
result: org.apache.spark.sql.DataFrame = [value: double, density: double]

scala> result.show()

+-----+-------------------+
|value|            density|
+-----+-------------------+
|  1.0|0.05399096651318806|
|  2.0|0.24197072451914337|
|  3.0| 0.3989422804014327|
|  4.0|0.24197072451914337|
|  5.0|0.05399096651318806|
+-----+-------------------+
```
## 6. Hbase & zookeeper

### 6.1 zookeeper
#### 5.1.1 安装zookeeper 
```bash
wget https://downloads.apache.org/zookeeper/zookeeper-3.8.1/apache-zookeeper-3.8.1-bin.tar.gz
tar -xzf apache-zookeeper-3.8.1-bin.tar.gz -C /opt/
```
#### 6.1.2 zoo.cfg
```bash
dataDir=/opt/zookeeper/data
server.1=m:2888:3888
server.2=s1:2888:3888
server.3=s2:2888:3888
```

#### 6.1.3  myid
```bash
# 主节点m
echo 1 > /opt/zookeeper/data/myid
# 从节点1 s1
echo 2 > /opt/zookeeper/data/myid
# 从节点2 s2
echo 3 > /opt/zookeeper/data/myid
```
#### 6.1.4 启动 & 查看选举情况
启动
>/opt/zookeeper/bin/zkServer.sh start

查看选举情况
>/opt/zookeeper/bin/zkServer.sh status
### 6.2 HBase
#### 6.2.1 hbase-site.xml
```bash
<configuration>
  <property>
    <name>hbase.rootdir</name>
    <value>hdfs://m:8020/hbase</value>
  </property>
  <property>
    <name>hbase.cluster.distributed</name>
    <value>true</value>
  </property>
  <property>
    <name>hbase.zookeeper.quorum</name>
    <value>m,s1,s2</value>
  </property>
  <property>
    <name>hbase.zookeeper.property.clientPort</name>
    <value>2181</value>
  </property>
  <property>
    <name>hbase.master.info.port</name>
    <value>16010</value>
  </property>
  <property>
    <name>hbase.regionserver.info.port</name>
    <value>16030</value>
  </property>
  <property>
    <name>hbase.wal.provider</name>
    <value>filesystem</value>
  </property>
  <property>
    <name>hbase.regionserver.hfile.async.writer.enabled</name>
    <value>false</value>
  </property>
</configuration>
```
#### 6.2.2 hbase-env.sh
```bash 
export JAVA_HOME=/usr/lib/jvm/bellsoft-java8.x86_64
export HBASE_MANAGES_ZK=false
export HBASE_CLASSPATH=$HADOOP_HOME/etc/hadoop
```

### 6.3 启动/关闭
启动
>start-hbase.sh

关闭
>stop-hbase.sh         

### 6.4 Hbase 因kill -9导致集群文件出现dead wal情况
#### 6.4.1 现象
>以Master 日志提示 KeeperErrorCode = NoNode for /hbase/master 或 hbase:meta 缺失为例

| 现象         |
| ------------ |
| Master 日志提示 KeeperErrorCode = NoNode for /hbase/master 或 hbase:meta 缺失|
|Region 卡在 OPENING / CLOSING 状态|
```bash
hbase:003:0> status
ERROR: KeeperErrorCode = NoNode for /hbase/master
For usage try 'help "status"!'
Took 0.1438 seconds

hbase:004:0> list
TABLE
ERROR: KeeperErrorCode = NoNode for /hbase/master
For usage try 'help "list"'
Took 0.0272 seconds
```
#### 6.4.2 学习环境抢救
```bash
hdfs dfs -rm -r /hbase/MasterData/WALs
```
#### 6.4.3 生产环境抢救
HBase 崩溃抢救（HBCK2）

> 以下步骤均在 **Master 节点** 执行，务必先 **停止 HBase 集群**（`stop-hbase.sh`）再操作。

#### 6.4.3.1 下载并编译 HBCK2
```bash
# 1. 克隆源码
git clone https://github.com/apache/hbase-operator-tools.git
cd hbase-operator-tools

# 2. 按需修改 HBase 版本（pom.xml 中 <hbase.version>3.4.1</hbase.version>）
vim hbase-hbck2/pom.xml

# 3. 编译
mvn clean package -DskipTests

# 产物路径
ls hbase-hbck2/target/hbase-hbck2-*-SNAPSHOT.jar

# 4. 导入环境变量
export HBCK2_JAR=/opt/hbase-operator-tools/hbase-hbck2/target/hbase-hbck2-1.3.0-SNAPSHOT.jar
alias hbck2="hbase --config $HBASE_HOME/conf hbck -j $HBCK2_JAR"
```

重新生成 hbase:meta（仅在 meta 表损坏时执行）
```bash
HBASE_CLASSPATH_PREFIX=$HBCK2_JAR \
  hbase org.apache.hbase.hbck1.OfflineMetaRepair -details
start-hbase.sh
```
重新分配命名空间表 Region
```bash

# 从 Master 日志提取编码后的 region name，例如：
# hbase:namespace,,123456789.725a0fe6c2c869d3d0a9ed82bfa80fa3.
hbck2 -skip assigns 725a0fe6c2c869d3d0a9ed82bfa80fa3
# 返回 [PID] 表示成功，-1 需重试
```
修复缺失/多余 Region
```bash
# 3-1 扫描 HDFS 中 Region 目录与 meta 不一致
hbck2 addFsRegionsMissingInMeta default:mytable
# 输出类似：
#   assigns 7be03127c5e0e2acfc7cae7ddfa9e29e e50b8c1adc38c942e226a8b2976f0c8c
# 3-2 重启 Master 后执行返回的 assigns
hbase-daemon.sh restart master
hbck2 assigns 7be03127c5e0e2acfc7cae7ddfa9e29e e50b8c1adc38c942e226a8b2976f0c8c
```
强制跳过卡住的 WAL/Procedure
```bash
hbase hbck2 bypass -o <WAL文件名> 
```<img width="1920" height="1080" alt="图片" src="https://github.com/user-attachments/assets/be5baccf-e60d-4b2a-84f5-4b1943d4d070" />
