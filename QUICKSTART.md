# 🚀 快速開始指南

## 📥 安裝步驟（5 分鐘完成）

### 步驟 1: 確保環境準備就緒

✅ 確認已安裝：
- Docker & Docker Compose
- Python 3.7+
- pip

### 步驟 2: 啟動 Kafka

```bash
# 在你的 docker-compose.yml 所在目錄執行
docker-compose up -d

# 等待約 10-15 秒讓 Kafka 完全啟動
```

### 步驟 3: 安裝 Python 套件

```bash
pip install -r requirements.txt
```

### 步驟 4: 開啟三個終端機

#### 終端機 1 - 資料產生端
```bash
python nba_producer.py
```

你會看到比賽數據開始產生：
```
✅ 成功連接到 Kafka: localhost:9092
📡 發送主題: nba-games
🏀 NBA 比賽模擬器啟動!
📤 [game_xxx] Lakers 23 - 18 Warriors | Q2 | 🏀 Lakers 三分球命中！
```

#### 終端機 2 - 網頁顯示端
```bash
python nba_consumer.py
```

你會看到：
```
🏀 NBA 比賽即時顯示系統
🌐 網頁地址: http://localhost:5000
📊 開始接收比賽數據...
```

#### 終端機 3（可選）- 監控
訪問這些網址：
- **比賽顯示**: http://localhost:5000
- **Kafka UI**: http://localhost:8080

### 步驟 5: 開啟瀏覽器

🎉 訪問 http://localhost:5000 即可看到即時比賽！

---

## 🎯 使用啟動腳本（更簡單）

如果你想更簡單，可以使用提供的啟動腳本：

```bash
chmod +x start.sh
./start.sh
```

然後按照選單操作即可！

---

## ⚡ 一鍵啟動（適合熟悉命令列的用戶）

```bash
# 1. 啟動 Kafka（背景執行）
docker-compose up -d

# 2. 安裝依賴
pip install -r requirements.txt

# 3. 啟動 Producer（背景執行）
python nba_producer.py &

# 4. 啟動 Consumer
python nba_consumer.py

# 5. 開啟瀏覽器訪問 http://localhost:5000
```

---

## 🛑 停止系統

```bash
# 停止 Python 程式: 按 Ctrl+C

# 停止 Kafka
docker-compose down
```

---

## ❓ 常見問題

### Q: 看不到比賽數據？
**A:** 確認以下事項：
1. Kafka 已經啟動：`docker-compose ps`
2. Producer 正在運行並輸出日誌
3. Consumer 正在運行並顯示接收數據
4. 瀏覽器已開啟 http://localhost:5000

### Q: 連接被拒絕？
**A:** 等待 10-15 秒讓 Kafka 完全啟動，然後重試。

### Q: 如何調整比賽速度？
**A:** 編輯 `nba_producer.py`，修改 `UPDATE_INTERVAL` 參數：
```python
UPDATE_INTERVAL = 1  # 更快（1秒更新）
UPDATE_INTERVAL = 5  # 更慢（5秒更新）
```

### Q: 如何增加比賽場數？
**A:** 編輯 `nba_producer.py`，修改 `NUM_GAMES` 參數：
```python
NUM_GAMES = 5  # 同時 5 場比賽
```

---

## 🎨 截圖預覽

啟動後，你會看到類似這樣的網頁：

```
┌─────────────────────────────────────────┐
│      🏀 NBA 即時比分                     │
│        實時追蹤所有比賽動態               │
└─────────────────────────────────────────┘

┌─────────────────────────────────────────┐
│ ● 即時更新中    進行中比賽: 3 場         │
└─────────────────────────────────────────┘

┌───────────────────┐  ┌───────────────────┐
│ 第 2 節  08:45   │  │ 第 3 節  05:12   │
│ 🔴 LIVE          │  │ 🔴 LIVE          │
│                  │  │                  │
│ 🏠 Lakers    45  │  │ 🏠 Warriors  67  │
│       VS         │  │       VS         │
│ ✈️ Celtics   38  │  │ ✈️ Heat      72  │
│                  │  │                  │
│ 🏀 Lakers 三分球  │  │ 🏀 Heat 罰球命中  │
│    命中！(+3分)   │  │    (+1分)        │
└───────────────────┘  └───────────────────┘
```

---

## 📞 需要幫助？

- 查看完整文檔：`README.md`
- 檢查 Kafka 狀態：訪問 http://localhost:8080
- 查看日誌：`docker-compose logs broker`

---

**祝你使用愉快！🏀**
