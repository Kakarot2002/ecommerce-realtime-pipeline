import os
import sys
import subprocess

print("=== SYSTEM INFO ===")
print(f"Python: {sys.executable}")
print(f"Python version: {sys.version}")

print("\n=== CHECKING JAVA ===")
result = subprocess.run(['where', 'java'], capture_output=True, text=True)
print("Java locations:", result.stdout)

result = subprocess.run(['java', '-version'], capture_output=True, text=True)
print("Java version:", result.stderr)

print("\n=== CHECKING HADOOP ===")
print("HADOOP_HOME:", os.environ.get('HADOOP_HOME', 'NOT SET'))
result = subprocess.run(
    ['C:\\hadoop\\bin\\winutils.exe', 'ls', 'C:\\'],
    capture_output=True, text=True
)
print("Winutils test:", result.stdout or result.stderr)

print("\n=== CHECKING PYSPARK LOCATION ===")
import pyspark
print("PySpark path:", pyspark.__file__)
print("PySpark version:", pyspark.__version__)

spark_home = os.path.dirname(pyspark.__file__)
print("Spark home:", spark_home)

print("\n=== CHECKING SPARK BIN ===")
spark_bin = os.path.join(spark_home, 'bin')
print("Spark bin exists:", os.path.exists(spark_bin))
if os.path.exists(spark_bin):
    print("Spark bin contents:", os.listdir(spark_bin))

print("\n=== CHECKING JAVA_HOME ===")
java_home = os.environ.get('JAVA_HOME', 'NOT SET')
print("JAVA_HOME:", java_home)
if java_home != 'NOT SET':
    print("JAVA_HOME exists:", os.path.exists(java_home))
    java_bin = os.path.join(java_home, 'bin', 'java.exe')
    print("java.exe exists:", os.path.exists(java_bin))

print("\n=== CHECKING TEMP DIR ===")
os.makedirs('C:/tmp/spark-temp', exist_ok=True)
print("C:/tmp/spark-temp exists:", os.path.exists('C:/tmp/spark-temp'))
print("C:/tmp writable:", os.access('C:/tmp', os.W_OK))

print("\n=== ALL ENVIRONMENT VARIABLES ===")
for key in ['JAVA_HOME', 'HADOOP_HOME', 'PATH', 'TEMP', 'TMP']:
    print(f"{key}: {os.environ.get(key, 'NOT SET')[:100]}")