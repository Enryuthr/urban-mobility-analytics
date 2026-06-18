import argparse
import urllib.request
from pathlib import Path
from urllib.error import HTTPError, URLError


PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
OUTPUT_DIR = PROJECT_ROOT / "data" / "raw"


def download_data(year: int, month: int, taxi_type: str = "yellow") -> None:
    """Download one NYC TLC parquet file into the raw data folder."""
    file_name = f"{taxi_type}_tripdata_{year}-{month:02d}.parquet"
    url = f"https://d37ci6vzurychx.cloudfront.net/trip-data/{file_name}"
    file_path = OUTPUT_DIR / file_name

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    if file_path.exists():
        print(f"[INFO] File already exists: {file_path}")
        return

    print(f"[1/3] Downloading {file_name}")
    print(f"Source: {url}")
    print(f"Target: {file_path}")

    try:
        urllib.request.urlretrieve(url, str(file_path))
    except HTTPError as exc:
        raise RuntimeError(f"HTTP error while downloading {url}: {exc.code} {exc.reason}") from exc
    except URLError as exc:
        raise RuntimeError(f"Network error while downloading {url}: {exc.reason}") from exc

    print(f"[3/3] Download complete: {file_path}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Download monthly NYC TLC parquet data.")
    parser.add_argument("--year", type=int, required=True, help="Data year, for example 2024.")
    parser.add_argument("--month", type=int, required=True, help="Data month, from 1 to 12.")
    parser.add_argument("--taxi-type", default="yellow", help="TLC taxi type, default: yellow.")
    args = parser.parse_args()

    download_data(args.year, args.month, args.taxi_type)
