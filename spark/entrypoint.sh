#!/bin/bash
if [ "$SPARK_MODE" = "master" ]; then
    ${SPARK_HOME}/sbin/start-master.sh
    tail -f ${SPARK_HOME}/logs/*

elif [ "$SPARK_MODE" = "worker" ]; then
    exec ${SPARK_HOME}/bin/spark-class \
        org.apache.spark.deploy.worker.Worker \
        ${SPARK_MASTER_URL}

elif [ "$SPARK_MODE" = "scorer" ]; then
    echo "⏳ Waiting for Kafka and Postgres..."
    sleep 25
    exec ${SPARK_HOME}/bin/spark-submit \
        --master local[2] \
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.7.1 \
        --conf spark.sql.shuffle.partitions=2 \
        --conf spark.driver.host=spark-scorer \
        /app/scoring_job.py
else
    echo "Set SPARK_MODE to master, worker, or scorer"
    exit 1
fi