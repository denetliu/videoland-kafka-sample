#!/bin/bash

# NBA 即時比賽模擬系統啟動腳本

echo "🏀 NBA 即時比賽模擬系統"
echo "================================"
echo ""
echo "請選擇要執行的操作："
echo ""
echo "1) 啟動 Kafka 環境 (docker-compose up)"
echo "2) 安裝 Python 依賴"
echo "3) 啟動資料產生端 (Producer)"
echo "4) 啟動網頁顯示端 (Consumer)"
echo "5) 停止 Kafka 環境 (docker-compose down)"
echo "6) 查看系統狀態"
echo "0) 退出"
echo ""
read -p "請輸入選項 [0-6]: " choice

case $choice in
    1)
        echo "🚀 啟動 Kafka 環境..."
        docker-compose up -d
        echo ""
        echo "✅ Kafka 已啟動！"
        echo "📊 Kafka UI: http://localhost:8080"
        ;;
    2)
        echo "📦 安裝 Python 依賴..."
        pip install -r requirements.txt
        echo "✅ 安裝完成！"
        ;;
    3)
        echo "🎮 啟動資料產生端..."
        python nba_producer.py
        ;;
    4)
        echo "🌐 啟動網頁顯示端..."
        echo "請在瀏覽器開啟: http://localhost:5000"
        python nba_consumer.py
        ;;
    5)
        echo "🛑 停止 Kafka 環境..."
        docker-compose down
        echo "✅ 已停止！"
        ;;
    6)
        echo "📊 系統狀態："
        echo ""
        echo "Docker 容器狀態："
        docker-compose ps
        echo ""
        echo "Kafka Topics："
        docker exec broker kafka-topics.sh --list --bootstrap-server localhost:9092 2>/dev/null || echo "無法連接到 Kafka"
        ;;
    0)
        echo "👋 再見！"
        exit 0
        ;;
    *)
        echo "❌ 無效的選項"
        exit 1
        ;;
esac
