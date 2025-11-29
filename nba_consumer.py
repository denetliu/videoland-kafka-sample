"""
NBA 比賽數據接收端
從 Kafka 消費數據並用網頁實時顯示
"""

import json
import threading
from flask import Flask, render_template, Response
from kafka import KafkaConsumer
from kafka.errors import KafkaError
import time

app = Flask(__name__)

# 全局變量儲存最新的比賽數據
latest_games = {}
games_lock = threading.Lock()

class NBAGameConsumer:
    def __init__(self, bootstrap_servers='localhost:9092', topic='nba-games', group_id='nba-viewer'):
        """初始化 Kafka Consumer"""
        self.topic = topic
        self.consumer = None
        self.bootstrap_servers = bootstrap_servers
        self.group_id = group_id
        self.running = False
        
    def connect(self):
        """連接到 Kafka"""
        try:
            self.consumer = KafkaConsumer(
                self.topic,
                bootstrap_servers=self.bootstrap_servers,
                group_id=self.group_id,
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                auto_offset_reset='latest',  # 從最新的消息開始讀取
                enable_auto_commit=True
            )
            print(f"✅ 成功連接到 Kafka: {self.bootstrap_servers}")
            print(f"📡 訂閱主題: {self.topic}")
            return True
        except Exception as e:
            print(f"❌ 連接失敗: {e}")
            return False
    
    def start_consuming(self):
        """開始消費數據"""
        if not self.connect():
            return
        
        self.running = True
        print("🎮 開始接收 NBA 比賽數據...")
        
        try:
            for message in self.consumer:
                if not self.running:
                    break
                
                game_data = message.value
                game_id = game_data.get('game_id')
                
                # 更新全局變量
                with games_lock:
                    latest_games[game_id] = game_data
                    
                    # 移除已結束超過 10 秒的比賽
                    finished_to_remove = []
                    for gid, game in latest_games.items():
                        if game.get('status') == '已結束':
                            finished_to_remove.append(gid)
                    
                    # 只保留最近結束的幾場比賽
                    if len(finished_to_remove) > 5:
                        for gid in finished_to_remove[:-5]:
                            if gid in latest_games:
                                del latest_games[gid]
                
                print(f"📥 [{game_id}] {game_data['home_team']} {game_data['home_score']} - {game_data['away_score']} {game_data['away_team']}")
                
        except KeyboardInterrupt:
            print("\n⏹️  停止接收...")
        finally:
            self.stop()
    
    def stop(self):
        """停止消費"""
        self.running = False
        if self.consumer:
            self.consumer.close()
            print("✅ 已關閉連接")

# 創建 consumer 實例
consumer = NBAGameConsumer(
    bootstrap_servers='localhost:9092',
    topic='nba-games',
    group_id='nba-web-viewer'
)

# 在背景線程中運行 consumer
def run_consumer():
    consumer.start_consuming()

consumer_thread = threading.Thread(target=run_consumer, daemon=True)
consumer_thread.start()

@app.route('/')
def index():
    """主頁面"""
    return render_template('index.html')

@app.route('/stream')
def stream():
    """Server-Sent Events 串流"""
    def event_stream():
        last_data = {}
        while True:
            with games_lock:
                current_games = dict(latest_games)
            
            # 只在數據變化時發送
            if current_games != last_data:
                data = json.dumps(list(current_games.values()), ensure_ascii=False)
                yield f"data: {data}\n\n"
                last_data = current_games
            
            time.sleep(0.5)  # 每 0.5 秒檢查一次
    
    return Response(event_stream(), mimetype='text/event-stream')

@app.route('/api/games')
def get_games():
    """API 端點：獲取當前所有比賽數據"""
    with games_lock:
        games_list = list(latest_games.values())
    return json.dumps(games_list, ensure_ascii=False)

if __name__ == '__main__':
    print("\n" + "=" * 80)
    print("🏀 NBA 比賽即時顯示系統")
    print("=" * 80)
    print("🌐 網頁地址: http://localhost:5001")
    print("📊 開始接收比賽數據...")
    print("=" * 80 + "\n")
    
    # 啟動 Flask 應用
    app.run(host='0.0.0.0', port=5001, debug=False, threaded=True)
