import os
import sys
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, when, isnan

# 1. Konfigurasi Path Dinamis
PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
RAW_DIR = PROJECT_ROOT / "data" / "raw"
FILE_PATH = RAW_DIR / "yellow_tripdata_2024-01.parquet"

# 2. Injeksi Environment untuk PySpark di Windows
os.environ['PYSPARK_PYTHON'] = sys.executable
os.environ['PYSPARK_DRIVER_PYTHON'] = sys.executable

def create_spark_session():
    """Membuat Spark Session lokal."""
    return SparkSession.builder \
        .appName("NYC_TLC_Data_Profiling") \
        .master("local[*]") \
        .config("spark.driver.memory", "2g") \
        .getOrCreate()

def profile_data():
    if not FILE_PATH.exists():
        print(f"[ERROR] File tidak ditemukan di: {FILE_PATH}")
        return

    spark = create_spark_session()
    
    print("\n[1/4] Membaca Dataset Raw (Parquet)...")
    df = spark.read.parquet(str(FILE_PATH))

    print("\n[2/4] Skema Data (Data Types):")
    df.printSchema()

    print("\n[3/4] Menghitung Total Baris...")
    total_rows = df.count()
    print(f"--> Total Trip Records: {total_rows:,} baris")

    print("\n[4/4] Data Quality Check (Missing Values & Anomali)...")
    critical_cols = [
        'tpep_pickup_datetime', 'passenger_count', 
        'trip_distance', 'fare_amount', 'PULocationID'
    ]
    
    print("\n-> Pengecekan Data Kosong (Null/NaN):")
    # Perbaikan: Logika dinamis berdasarkan tipe data
    dtypes_dict = dict(df.dtypes)
    null_exprs = []
    
    for c in critical_cols:
        if dtypes_dict[c] in ['double', 'float']:
            # Jika tipe angka desimal, cek Null DAN NaN
            expr = count(when(col(c).isNull() | isnan(c), c)).alias(c)
        else:
            # Jika tipe lain (Timestamp, Int, String), hanya cek Null
            expr = count(when(col(c).isNull(), c)).alias(c)
        null_exprs.append(expr)
        
    df.select(null_exprs).show()

    print("-> Pengecekan Anomali Bisnis (Tarif Negatif atau Jarak 0):")
    anomalies = df.filter((col("fare_amount") < 0) | (col("trip_distance") <= 0)).count()
    print(f"--> Ditemukan {anomalies:,} baris dengan anomali tarif/jarak.")
    print("--> Catatan: Data ini tidak akan kita hapus sekarang. Kita akan membersihkannya di Silver Layer.\n")

    spark.stop()

if __name__ == "__main__":
    profile_data()