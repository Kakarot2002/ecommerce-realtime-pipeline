import os
import sys

# Set all env vars before anything else
os.environ['HADOOP_HOME']          = 'C:\\hadoop'
os.environ['HADOOP_USER_NAME']     = 'hadoop'
os.environ['PYSPARK_PYTHON']       = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON']= sys.executable

# Add hadoop to PATH
os.environ['PATH'] = 'C:\\hadoop\\bin;' + os.environ.get('PATH', '')

# Create temp dirs
os.makedirs('C:/tmp/spark-temp', exist_ok=True)
os.makedirs('C:/tmp/spark-events', exist_ok=True)

from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName('test') \
    .master('local[*]') \
    .config('spark.driver.extraJavaOptions',
            '-Djava.io.tmpdir=C:\\\\tmp\\\\spark-temp') \
    .config('spark.executor.extraJavaOptions',
            '-Djava.io.tmpdir=C:\\\\tmp\\\\spark-temp') \
    .config('spark.local.dir',            'C:/tmp/spark-temp') \
    .config('spark.sql.shuffle.partitions','2') \
    .config('spark.ui.enabled',           'false') \
    .config('spark.eventLog.enabled',     'false') \
    .getOrCreate()

spark.sparkContext.setLogLevel('ERROR')
print('Spark session created OK!')

df = spark.createDataFrame([('hello', 1), ('world', 2)], ['word', 'count'])
df.show()
print('Spark working perfectly!')
spark.stop()