#!/usr/bin/env python3
"""
環境檢查腳本
檢查 Python 版本和必要套件是否已安裝
"""

import sys
import subprocess

def check_python_version():
    """檢查 Python 版本"""
    version = sys.version_info
    print(f"🐍 Python 版本: {version.major}.{version.minor}.{version.micro}")
    
    if version.major < 3 or (version.major == 3 and version.minor < 8):
        print("❌ Python 版本過低！")
        print("   最低要求: Python 3.8")
        print("   建議版本: Python 3.9, 3.10, 或 3.11")
        return False
    elif version.minor >= 8 and version.minor <= 11:
        print("✅ Python 版本符合要求！")
        return True
    else:
        print("⚠️  Python 版本較新，應該可以正常運作")
        return True

def check_package(package_name):
    """檢查套件是否已安裝"""
    try:
        __import__(package_name.replace('-', '_'))
        return True
    except ImportError:
        return False

def check_packages():
    """檢查必要套件"""
    packages = {
        'kafka-python': 'kafka',
        'Flask': 'flask'
    }
    
    print("\n📦 檢查套件安裝狀態:")
    all_installed = True
    
    for package_display, package_import in packages.items():
        if check_package(package_import):
            print(f"   ✅ {package_display} - 已安裝")
        else:
            print(f"   ❌ {package_display} - 未安裝")
            all_installed = False
    
    return all_installed

def check_docker():
    """檢查 Docker 是否安裝且運行"""
    print("\n🐳 檢查 Docker 狀態:")
    try:
        result = subprocess.run(['docker', '--version'], 
                              capture_output=True, 
                              text=True, 
                              timeout=5)
        if result.returncode == 0:
            print(f"   ✅ Docker 已安裝: {result.stdout.strip()}")
            
            # 檢查 Docker 是否運行
            result = subprocess.run(['docker', 'ps'], 
                                  capture_output=True, 
                                  text=True, 
                                  timeout=5)
            if result.returncode == 0:
                print("   ✅ Docker 正在運行")
                return True
            else:
                print("   ⚠️  Docker 未運行，請啟動 Docker")
                return False
        else:
            print("   ❌ Docker 未正確安裝")
            return False
    except FileNotFoundError:
        print("   ❌ Docker 未安裝")
        return False
    except subprocess.TimeoutExpired:
        print("   ⚠️  Docker 檢查超時")
        return False

def main():
    print("=" * 60)
    print("🔍 NBA Kafka 系統環境檢查")
    print("=" * 60)
    
    # 檢查 Python 版本
    python_ok = check_python_version()
    
    # 檢查套件
    packages_ok = check_packages()
    
    # 檢查 Docker
    docker_ok = check_docker()
    
    # 總結
    print("\n" + "=" * 60)
    print("📋 檢查結果總結:")
    print("=" * 60)
    
    if python_ok and packages_ok and docker_ok:
        print("✅ 所有環境檢查通過！可以開始使用系統。")
        print("\n🚀 下一步:")
        print("   1. 啟動 Kafka: docker-compose up -d")
        print("   2. 執行 Producer: python nba_producer.py")
        print("   3. 執行 Consumer: python nba_consumer.py")
        print("   4. 開啟瀏覽器: http://localhost:5000")
    else:
        print("⚠️  有些項目需要處理:")
        if not python_ok:
            print("   - 請升級 Python 到 3.8 或更高版本")
        if not packages_ok:
            print("   - 請執行: pip install -r requirements.txt")
        if not docker_ok:
            print("   - 請安裝並啟動 Docker")
    
    print("=" * 60)

if __name__ == "__main__":
    main()
