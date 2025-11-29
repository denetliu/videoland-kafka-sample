"""
NBA 比賽數據產生端
持續產生模擬的 NBA 比賽對戰狀況與成績，並發送到 Kafka
"""

import json
import random
import time
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import KafkaError

# NBA 球隊列表
NBA_TEAMS = [
    "Lakers", "Warriors", "Celtics", "Heat", "Nets",
    "Bucks", "76ers", "Mavericks", "Suns", "Clippers",
    "Nuggets", "Bulls", "Knicks", "Raptors", "Grizzlies",
    "Hawks", "Cavaliers", "Pelicans", "Timberwolves", "Kings"
]

class NBAGameSimulator:
    def __init__(self, bootstrap_servers='localhost:9092', topic='nba-games'):
        """初始化 Kafka Producer"""
        self.topic = topic
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None
        )
        self.games = {}  # 儲存進行中的比賽
        print(f"✅ 成功連接到 Kafka: {bootstrap_servers}")
        print(f"📡 發送主題: {topic}")
        
    def create_new_game(self):
        """創建新的比賽"""
        # 隨機選擇兩支不同的球隊
        teams = random.sample(NBA_TEAMS, 2)
        game_id = f"game_{int(time.time())}_{random.randint(1000, 9999)}"
        
        game = {
            "game_id": game_id,
            "home_team": teams[0],
            "away_team": teams[1],
            "home_score": 0,
            "away_score": 0,
            "quarter": 1,
            "time_remaining": "12:00",
            "status": "進行中",
            "last_event": f"{teams[0]} vs {teams[1]} - 比賽開始!",
            "timestamp": datetime.now().isoformat()
        }
        
        self.games[game_id] = game
        return game
    
    def simulate_game_event(self, game):
        """模擬比賽事件"""
        events = [
            "得分", "三分球", "罰球", "籃板", "助攻", "抄截", "阻攻", "失誤"
        ]
        
        event = random.choice(events)
        scoring_team = random.choice(["home", "away"])
        
        # 更新分數
        if event in ["得分", "三分球", "罰球"]:
            if event == "三分球":
                points = 3
                event_desc = "三分球命中"
            elif event == "罰球":
                points = 1
                event_desc = "罰球命中"
            else:
                points = 2
                event_desc = "上籃得分"
            
            if scoring_team == "home":
                game["home_score"] += points
                team_name = game["home_team"]
            else:
                game["away_score"] += points
                team_name = game["away_team"]
            
            game["last_event"] = f"🏀 {team_name} {event_desc}！ (+{points}分)"
        else:
            team_name = game["home_team"] if scoring_team == "home" else game["away_team"]
            game["last_event"] = f"📊 {team_name} {event}"
        
        # 更新時間
        minutes = random.randint(0, 11)
        seconds = random.randint(0, 59)
        game["time_remaining"] = f"{minutes:02d}:{seconds:02d}"
        
        # 有機會進入下一節或結束比賽
        if random.random() < 0.05:  # 5% 機會進入下一節
            if game["quarter"] < 4:
                game["quarter"] += 1
                game["time_remaining"] = "12:00"
                game["last_event"] = f"🔔 第 {game['quarter']} 節開始"
            else:
                game["status"] = "已結束"
                winner = game["home_team"] if game["home_score"] > game["away_score"] else game["away_team"]
                game["last_event"] = f"🏆 比賽結束！{winner} 獲勝！"
        
        game["timestamp"] = datetime.now().isoformat()
        return game
    
    def send_game_update(self, game):
        """發送比賽更新到 Kafka"""
        try:
            future = self.producer.send(
                self.topic,
                key=game["game_id"],
                value=game
            )
            # 等待發送完成
            record_metadata = future.get(timeout=10)
            print(f"📤 [{game['game_id']}] {game['home_team']} {game['home_score']} - {game['away_score']} {game['away_team']} | Q{game['quarter']} | {game['last_event']}")
            return True
        except KafkaError as e:
            print(f"❌ 發送失敗: {e}")
            return False
    
    def run(self, num_games=3, update_interval=2):
        """
        運行模擬器
        :param num_games: 同時進行的比賽數量
        :param update_interval: 更新間隔（秒）
        """
        print(f"\n🏀 NBA 比賽模擬器啟動！")
        print(f"📊 同時進行 {num_games} 場比賽")
        print(f"⏱️  每 {update_interval} 秒更新一次")
        print("=" * 80)
        
        # 創建初始比賽
        for _ in range(num_games):
            game = self.create_new_game()
            self.send_game_update(game)
            time.sleep(0.5)
        
        try:
            while True:
                # 更新每場比賽
                finished_games = []
                for game_id, game in self.games.items():
                    if game["status"] == "進行中":
                        updated_game = self.simulate_game_event(game)
                        self.send_game_update(updated_game)
                    elif game["status"] == "已結束":
                        finished_games.append(game_id)
                
                # 移除已結束的比賽並創建新比賽
                for game_id in finished_games:
                    del self.games[game_id]
                    new_game = self.create_new_game()
                    self.send_game_update(new_game)
                    print(f"🆕 創建新比賽: {new_game['home_team']} vs {new_game['away_team']}")
                
                time.sleep(update_interval)
                
        except KeyboardInterrupt:
            print("\n\n⏹️  停止模擬器...")
            self.producer.close()
            print("✅ 已關閉連接")

def main():
    # 配置參數
    BOOTSTRAP_SERVERS = 'localhost:9092'  # Kafka 伺服器地址
    TOPIC = 'nba-games'  # Kafka 主題名稱
    NUM_GAMES = 3  # 同時進行的比賽數量
    UPDATE_INTERVAL = 2  # 更新間隔（秒）
    
    # 創建並運行模擬器
    simulator = NBAGameSimulator(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        topic=TOPIC
    )
    
    simulator.run(
        num_games=NUM_GAMES,
        update_interval=UPDATE_INTERVAL
    )

if __name__ == "__main__":
    main()
