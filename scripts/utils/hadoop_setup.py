"""
Utility script to download Hadoop binaries (winutils.exe, hadoop.dll)
required for PySpark to run on Windows.

This avoids committing large binary files to the Git repository.
"""
import os
import requests
import zipfile
import shutil
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
HADOOP_DIR = PROJECT_ROOT / "hadoop"
HADOOP_BIN_DIR = HADOOP_DIR / "bin"

# URL for a community-maintained winutils repository
WINUTILS_URL = "https://github.com/kontext-ai/winutils/raw/master/hadoop-3.3.1/winutils.exe"
HADOOP_DLL_URL = "https://github.com/kontext-ai/winutils/raw/master/hadoop-3.3.1/hadoop.dll"


def download_file(url: str, dest_path: Path):
    """Download a file from a URL to a destination path."""
    if dest_path.exists():
        print(f"✔️  File already exists: {dest_path.name}")
        return

    print(f"⬇️  Downloading {dest_path.name} from {url}...")
    try:
        response = requests.get(url, stream=True)
        response.raise_for_status()  # Raise an exception for bad status codes
        with open(dest_path, "wb") as f:
            for chunk in response.iter_content(chunk_size=8192):
                f.write(chunk)
        print(f"✅  Successfully downloaded {dest_path.name}")
    except requests.exceptions.RequestException as e:
        print(f"❌  Failed to download {dest_path.name}. Error: {e}")
        # Clean up partially downloaded file
        if dest_path.exists():
            dest_path.unlink()
        raise


def main():
    """Main function to set up Hadoop binaries."""
    print("--- Setting up Hadoop binaries for Windows ---")
    HADOOP_BIN_DIR.mkdir(parents=True, exist_ok=True)

    download_file(WINUTILS_URL, HADOOP_BIN_DIR / "winutils.exe")
    download_file(HADOOP_DLL_URL, HADOOP_BIN_DIR / "hadoop.dll")

    print("\n🎉 Hadoop setup complete.")

if __name__ == "__main__":
    main()