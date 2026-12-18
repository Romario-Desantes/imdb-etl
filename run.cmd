@echo off
rem Запуск ETL у Docker-контейнері з Apache Spark (офіційний образ spark:python3)
rem приклад: run.cmd test   або   run.cmd stage   або   run.cmd task1 task2
docker run --rm -v "%cd%":/app -w /app -e SPARK_CONF_DIR=/app/conf -e PYTHONIOENCODING=utf-8 spark:python3 /opt/spark/bin/spark-submit --driver-memory 4g main.py %*
