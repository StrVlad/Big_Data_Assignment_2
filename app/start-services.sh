#!/bin/bash
set -euo pipefail

printf "cluster-slave-1\n" > "${HADOOP_HOME}/etc/hadoop/workers"
printf "cluster-slave-1\n" > "${HADOOP_HOME}/etc/hadoop/slaves"

$HADOOP_HOME/sbin/start-dfs.sh
$HADOOP_HOME/sbin/start-yarn.sh
mapred --daemon start historyserver

jps -lm
hdfs dfsadmin -report || true
hdfs dfsadmin -safemode leave || true

hdfs dfs -mkdir -p /user/root

echo "Scala version:"
scala -version
jps -lm
