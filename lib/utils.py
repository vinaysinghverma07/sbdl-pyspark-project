import os
import glob
from pyspark.sql import SparkSession
from lib.ConfigLoader import get_spark_conf

# Points ivy cache to a folder inside your project directory
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
JARS_DIR = os.path.join(PROJECT_ROOT, "jars")
LOG4J_CONF = os.path.join(PROJECT_ROOT, "log4j.properties")
LOGS_DIR = os.path.join(PROJECT_ROOT, "logs")

# Collect every .jar file located inside the project jars directory
jar_files = ",".join(glob.glob(os.path.join(JARS_DIR, "*.jar")))


def get_spark_session(env):
    """

    :return:
    """
    if env == "LOCAL":
        return SparkSession.builder \
            .config(conf=get_spark_conf(env)) \
            .config("spark.jars", jar_files) \
            .config('spark.sql.autoBroadcastJoinThreshold',-1) \
            .config('spark.sql.adaptive.enabled','false') \
            .config("spark.driver.extraJavaOptions",
                    "-Dlog4j.configuration=file:log4j.properties")\
            .master("local[2]") \
            .enableHiveSupport() \
            .appName("sbdl-local") \
            .config("spark.driver.host", "127.0.0.1") \
            .config("spark.driver.bindAddress", "127.0.0.1") \
            .getOrCreate()
    else:
        return SparkSession.builder \
            .config(conf=get_spark_conf(env)) \
            .enableHiveSupport() \
            .config("spark.jars", jar_files) \
            .getOrCreate()
