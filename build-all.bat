@echo off
echo ==========================================
echo Building SentinelStream Project
echo ==========================================

echo 1. Building Flink Processor...
call build-flink.bat

echo 2. Building Backend Container...
docker-compose build backend

echo ==========================================
echo Build Complete!
echo Run 'docker-compose up -d' to start the system.
echo ==========================================
