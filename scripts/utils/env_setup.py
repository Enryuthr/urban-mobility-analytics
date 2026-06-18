import os
from pathlib import Path
from dotenv import load_dotenv

# 1. Mendapatkan Root Directory secara dinamis
# Menghitung path: file saat ini (env_setup.py) -> utils -> scripts -> root
PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent

# 2. Mendefinisikan struktur folder data berdasarkan root
DATA_DIR = PROJECT_ROOT / "data"
RAW_DIR = DATA_DIR / "raw"
BRONZE_DIR = DATA_DIR / "bronze"

# 3. Load Environment Variables dari .env
env_path = PROJECT_ROOT / ".env"
load_dotenv(dotenv_path=env_path)

def test_environment():
    """Fungsi untuk memvalidasi setup path dan kredensial."""
    print("=== ENVIRONMENT TEST ===")
    print(f"Project Root: {PROJECT_ROOT}")
    print(f"Raw Data Path: {RAW_DIR}")
    
    # Validasi apakah kredensial terbaca
    db_user = os.getenv("POSTGRES_USER")
    db_port = os.getenv("POSTGRES_PORT")
    
    if db_user:
        print(f"[OK] Database User terbaca: {db_user}")
    else:
        print("[ERROR] Database User tidak ditemukan. Cek file .env!")
        
    # Pastikan folder data eksis
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    print(f"[OK] Direktori raw siap di: {RAW_DIR}")

if __name__ == "__main__":
    test_environment()