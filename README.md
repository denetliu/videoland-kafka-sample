# 🏀 NBA 即時比賽模擬系統

這是一個基於 Kafka 的 NBA 比賽即時數據模擬與顯示系統。

## 📋 系統架構

```
┌─────────────────┐      ┌─────────────┐      ┌─────────────────┐
│  nba_producer   │ ---> │   Kafka     │ ---> │  nba_consumer   │
│  (資料產生端)    │      │  (Message)  │      │  (網頁顯示端)    │
│                 │      │   Broker    │      │                 │
└─────────────────┘      └─────────────┘      └─────────────────┘
```

## 🚀 快速開始

### 1. 啟動 Kafka 環境

```bash
# 確保你在 docker-compose.yml 所在的目錄
docker-compose up -d

# 檢查服務狀態
docker-compose ps
```

### 2. 安裝 Python 依賴

```bash
pip install -r requirements.txt
```

### 3. 啟動資料產生端

在第一個終端機執行：

```bash
python nba_producer.py
```

你會看到類似輸出：
```
✅ 成功連接到 Kafka: localhost:9092
📡 發送主題: nba-games
🏀 NBA 比賽模擬器啟動!
📊 同時進行 3 場比賽
⏱️  每 2 秒更新一次
================================================================================
📤 [game_xxx] Lakers 23 - 18 Warriors | Q2 | 🏀 Lakers 三分球命中！ (+3分)
```

### 4. 啟動網頁顯示端

在第二個終端機執行：

```bash
python nba_consumer.py
```

你會看到：
```
================================================================================
🏀 NBA 比賽即時顯示系統
================================================================================
🌐 網頁地址: http://localhost:5001
📊 開始接收比賽數據...
================================================================================
```

### 5. 開啟瀏覽器

訪問 http://localhost:5001 即可看到即時更新的 NBA 比賽數據！

## 🎮 功能特色

### 資料產生端 (nba_producer.py)

- ✅ 自動產生模擬的 NBA 比賽數據
- ✅ 支援多場比賽同時進行
- ✅ 模擬各種比賽事件（得分、三分球、罰球、籃板等）
- ✅ 自動更新比賽節數和時間
- ✅ 比賽結束後自動創建新比賽
- ✅ 彩色終端輸出，清晰顯示比賽狀態

### 網頁顯示端 (nba_consumer.py)

- ✅ 即時接收 Kafka 數據
- ✅ 使用 Server-Sent Events (SSE) 實現網頁即時更新
- ✅ 美觀的響應式網頁界面
- ✅ 自動區分進行中和已結束的比賽
- ✅ 動態顯示比分、時間、事件
- ✅ 支援多場比賽同時顯示

## 🛠️ 配置說明

### 修改 Producer 配置

編輯 `nba_producer.py` 中的參數：

```python
BOOTSTRAP_SERVERS = 'localhost:9092'  # Kafka 伺服器地址
TOPIC = 'nba-games'                   # 主題名稱
NUM_GAMES = 3                         # 同時進行的比賽數量
UPDATE_INTERVAL = 2                   # 更新間隔（秒）
```

### 修改 Consumer 配置

編輯 `nba_consumer.py` 中的參數：

```python
bootstrap_servers='localhost:9092'    # Kafka 伺服器地址
topic='nba-games'                     # 主題名稱
group_id='nba-web-viewer'             # 消費者群組 ID
```

## 📊 查看 Kafka 管理介面

訪問 http://localhost:8080 可以查看 Kafka UI，監控：
- Topic 狀態
- 消息數量
- Consumer 群組狀態

## 🔧 故障排除

### 問題：無法連接到 Kafka

**解決方案：**
```bash
# 1. 檢查 Kafka 容器是否運行
docker-compose ps

# 2. 查看 Kafka 日誌
docker-compose logs broker

# 3. 重啟 Kafka
docker-compose restart broker
```

### 問題：網頁無法顯示數據

**解決方案：**
1. 確認 Producer 正在運行
2. 確認 Consumer 正在運行並顯示接收日誌
3. 檢查瀏覽器控制台是否有錯誤
4. 清除瀏覽器緩存後重新整理

### 問題：Producer 無法發送數據

**解決方案：**
```bash
# 確認 Kafka Topic 是否存在
docker exec -it broker kafka-topics.sh --list --bootstrap-server localhost:9092

# 手動創建 Topic（如果不存在）
docker exec -it broker kafka-topics.sh --create \
  --topic nba-games \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 1
```

## 🎯 技術棧

- **消息隊列**: Apache Kafka 3.9.1
- **Python 庫**: 
  - kafka-python: Kafka 客戶端
  - Flask: Web 框架
- **前端**: HTML5 + CSS3 + JavaScript (Server-Sent Events)
- **容器化**: Docker & Docker Compose

## 📝 資料格式

每個比賽事件的 JSON 格式：

```json
{
  "game_id": "game_1234567890_5678",
  "home_team": "Lakers",
  "away_team": "Warriors",
  "home_score": 95,
  "away_score": 88,
  "quarter": 4,
  "time_remaining": "05:32",
  "status": "進行中",
  "last_event": "🏀 Lakers 三分球命中！ (+3分)",
  "timestamp": "2025-11-20T10:30:45.123456"
}
```

## 🛑 停止系統

```bash
# 1. 在 Producer 終端按 Ctrl+C
# 2. 在 Consumer 終端按 Ctrl+C
# 3. 停止 Kafka
docker-compose down
```

## 🎨 自訂功能

### 添加更多球隊

編輯 `nba_producer.py` 中的 `NBA_TEAMS` 列表：

```python
NBA_TEAMS = [
    "Lakers", "Warriors", "Celtics", 
    # 添加更多球隊...
]
```

### 調整比賽速度

修改 `nba_producer.py` 中的 `UPDATE_INTERVAL`：
- 更快：設定為 1 秒
- 更慢：設定為 5 秒

### 改變網頁樣式

編輯 `templates/index.html` 中的 CSS 樣式。

## 📚 進階應用

- 添加歷史數據儲存（使用資料庫）
- 實現數據分析功能
- 添加用戶認證
- 支援多種運動項目
- 添加推播通知

## 📧 聯絡資訊

如有問題或建議，歡迎提出 Issue！

---

Made with ❤️ for NBA fans
