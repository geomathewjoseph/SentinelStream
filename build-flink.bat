@echo off
echo Building Flink Processor using Docker...
docker run --rm -v "%cd%/flink-processor:/app" -w /app maven:3.9-eclipse-temurin-17 mvn clean package -DskipTests
echo Flink Processor build complete.
