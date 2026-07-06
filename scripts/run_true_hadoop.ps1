$ErrorActionPreference = "Stop"

docker compose up -d namenode datanode resourcemanager nodemanager historyserver

$env:JUFENG_HDFS_BACKEND = "docker"
$env:JUFENG_MAPREDUCE_BACKEND = "docker"
$env:JUFENG_HDFS_ROOT = "/jufeng_monitor"
$env:JUFENG_HADOOP_STREAMING_JAR = "/opt/hadoop-3.2.1/share/hadoop/tools/lib/hadoop-streaming-3.2.1.jar"
$env:JUFENG_HADOOP_STREAMING_WORKER = (Resolve-Path ".\scripts\hadoop_streaming_worker.pl").Path
$env:JUFENG_HADOOP_STREAMING_INTERPRETER = "perl"
$env:JUFENG_MAPREDUCE_TIMEOUT = "900"

python manage.py migrate
python manage.py coursework_acceptance --force --strict-hadoop

Write-Host ""
Write-Host "真 Hadoop 集群验收已通过。"
Write-Host "启动系统: python manage.py runserver"
Write-Host "系统地址: http://127.0.0.1:8000/"
Write-Host "NameNode: http://127.0.0.1:9870/"
Write-Host "YARN: http://127.0.0.1:8088/"
