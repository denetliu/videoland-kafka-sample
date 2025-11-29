#!/usr/bin/env python3
"""
Kafka 連接除錯腳本
診斷 Kafka 連接問題
"""

import subprocess
import socket
import time
import sys

def print_section(title):
    """列印區塊標題"""
    print("\n" + "=" * 70)
    print(f"🔍 {title}")
    print("=" * 70)

def check_docker_running():
    """檢查 Docker 容器狀態"""
    print_section("步驟 1: 檢查 Docker 容器")
    
    try:
        result = subprocess.run(
            ['docker', 'ps', '--filter', 'name=broker', '--format', '{{.Names}}\t{{.Status}}'],
            capture_output=True,
            text=True,
            timeout=10
        )
        
        if result.returncode == 0:
            output = result.stdout.strip()
            if output:
                print(f"✅ 找到 Kafka 容器:")
                print(f"   {output}")
                
                # 檢查是否 healthy
                if "Up" in output:
                    print("✅ 容器正在運行")
                    return True
                else:
                    print("❌ 容器未運行")
                    return False
            else:
                print("❌ 找不到名為 'broker' 的容器")
                print("💡 請執行: docker-compose up -d")
                return False
        else:
            print(f"❌ Docker 命令執行失敗: {result.stderr}")
            return False
            
    except FileNotFoundError:
        print("❌ Docker 未安裝或不在 PATH 中")
        return False
    except Exception as e:
        print(f"❌ 檢查時發生錯誤: {e}")
        return False

def check_kafka_port():
    """檢查 Kafka 端口是否開放"""
    print_section("步驟 2: 檢查 Kafka 端口 (9092)")
    
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(5)
        result = sock.connect_ex(('localhost', 9092))
        sock.close()
        
        if result == 0:
            print("✅ 端口 9092 開放且可連接")
            return True
        else:
            print("❌ 無法連接到 localhost:9092")
            print("💡 可能原因:")
            print("   1. Kafka 還在啟動中（需要等待 10-30 秒）")
            print("   2. 端口映射配置錯誤")
            print("   3. Docker 網絡問題")
            return False
            
    except Exception as e:
        print(f"❌ 檢查端口時發生錯誤: {e}")
        return False

def check_kafka_logs():
    """檢查 Kafka 日誌"""
    print_section("步驟 3: 檢查 Kafka 日誌（最後 20 行）")
    
    try:
        result = subprocess.run(
            ['docker', 'logs', '--tail', '20', 'broker'],
            capture_output=True,
            text=True,
            timeout=10
        )
        
        if result.returncode == 0:
            logs = result.stdout
            print(logs)
            
            # 檢查是否有錯誤關鍵字
            if "started" in logs.lower() or "ready" in logs.lower():
                print("\n✅ Kafka 似乎已經啟動")
                return True
            elif "error" in logs.lower() or "exception" in logs.lower():
                print("\n⚠️  日誌中發現錯誤，請檢查上方日誌")
                return False
            else:
                print("\n⏳ Kafka 可能還在啟動中")
                return False
        else:
            print(f"❌ 無法讀取日誌: {result.stderr}")
            return False
            
    except Exception as e:
        print(f"❌ 讀取日誌時發生錯誤: {e}")
        return False

def test_kafka_connection():
    """測試 Kafka 連接"""
    print_section("步驟 4: 測試 Kafka 連接")
    
    try:
        print("正在嘗試連接 Kafka...")
        from kafka import KafkaProducer
        from kafka.errors import KafkaError
        
        producer = KafkaProducer(
            bootstrap_servers='localhost:9092',
            request_timeout_ms=10000,
            api_version_auto_timeout_ms=10000
        )
        
        print("✅ 成功連接到 Kafka!")
        producer.close()
        return True
        
    except Exception as e:
        print(f"❌ 連接失敗: {e}")
        return False

def check_docker_compose_config():
    """檢查 docker-compose.yml 配置"""
    print_section("步驟 5: 檢查 Docker Compose 配置")
    
    try:
        result = subprocess.run(
            ['docker', 'inspect', 'broker', '--format', '{{json .NetworkSettings.Ports}}'],
            capture_output=True,
            text=True,
            timeout=10
        )
        
        if result.returncode == 0:
            print("端口映射配置:")
            print(result.stdout)
            
            if '9092' in result.stdout and '0.0.0.0' in result.stdout:
                print("✅ 端口映射看起來正確")
                return True
            else:
                print("⚠️  端口映射可能有問題")
                return False
        else:
            print(f"❌ 無法檢查配置: {result.stderr}")
            return False
            
    except Exception as e:
        print(f"❌ 檢查配置時發生錯誤: {e}")
        return False

def main():
    print("🏀 NBA Kafka 系統 - Kafka 連接除錯工具")
    print("=" * 70)
    
    # 執行所有檢查
    checks = [
        ("Docker 容器", check_docker_running),
        ("Kafka 端口", check_kafka_port),
        ("Kafka 日誌", check_kafka_logs),
        ("Docker 配置", check_docker_compose_config),
        ("Kafka 連接", test_kafka_connection),
    ]
    
    results = {}
    for name, check_func in checks:
        try:
            results[name] = check_func()
        except Exception as e:
            print(f"\n❌ 檢查 '{name}' 時發生錯誤: {e}")
            results[name] = False
    
    # 總結
    print_section("診斷總結")
    
    all_passed = all(results.values())
    
    if all_passed:
        print("🎉 所有檢查都通過！")
        print("\n✅ Kafka 運行正常，你可以執行:")
        print("   python nba_producer.py")
    else:
        print("⚠️  發現一些問題，請參考下方建議:\n")
        
        if not results.get("Docker 容器", False):
            print("❌ Docker 容器問題:")
            print("   1. 確認 Docker 已啟動")
            print("   2. 執行: docker-compose up -d")
            print("   3. 等待 15-30 秒讓 Kafka 完全啟動")
            
        if not results.get("Kafka 端口", False):
            print("\n❌ 端口連接問題:")
            print("   1. Kafka 可能還在啟動，請等待 15-30 秒")
            print("   2. 檢查 docker-compose.yml 配置（見下方解決方案）")
            print("   3. 執行: docker-compose restart broker")
            
        if not results.get("Kafka 連接", False):
            print("\n❌ Kafka 連接問題:")
            print("   1. 檢查 docker-compose.yml 的 KAFKA_ADVERTISED_LISTENERS")
            print("   2. 應該包含: PLAINTEXT://localhost:9092")
            print("   3. 參考下方的修正配置")
    
    print("\n" + "=" * 70)
    print("💡 常見解決方案")
    print("=" * 70)
    print("""
方案 1: 等待 Kafka 完全啟動
--------------------------
Kafka 啟動需要 15-30 秒，請等待後重試:

    docker-compose up -d
    sleep 30
    python nba_producer.py


方案 2: 修正 docker-compose.yml 配置（推薦）
------------------------------------------
你的 docker-compose.yml 可能需要修正 KAFKA_ADVERTISED_LISTENERS。
請將 broker 的環境變數改為:

    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092  # ← 改這裡
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      ...

然後重啟:
    docker-compose down
    docker-compose up -d
    sleep 30


方案 3: 檢查 Kafka 日誌
-----------------------
查看詳細錯誤訊息:

    docker-compose logs broker

    
方案 4: 完全重啟
----------------
    docker-compose down -v  # 刪除所有資料
    docker-compose up -d
    sleep 30
    python nba_producer.py
""")

if __name__ == "__main__":
    main()
