import calendar
import subprocess
import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List

import requests
import yaml

# Configure structured logging for pipeline observability
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger(__name__)

def load_config(config_path: str = "config/settings.yaml") -> dict:
    """Load pipeline configuration from YAML file."""
    with open(config_path, "r", encoding="utf-8") as file:
        return yaml.safe_load(file)

def load_metadata(metadata_path:Path) -> Dict[str, dict]:
    """Load existing ETL metadata JSON for incremental tracking."""
    if not metadata_path.exists():
        return {}
    with open(metadata_path, "r", encoding="utf-8") as file:
        return json.load(file)

def save_metadata(metadata_path:Path, metadata: Dict[str, dict]) -> None:
    """Persist ETL metadata dictionary to disk as formatted JSON."""
    metadata_path.parent.mkdir(parents=True, exist_ok=True)
    with open(metadata_path, "w", encoding="utf-8") as file:
        json.dump(metadata, file, indent=2)

def update_metadata(
        metadata: Dict[str,dict],
        metadata_path: Path,
        key: str,
        status: str,
        file_path: Path,
        extra: dict | None = None
) -> None:
    """ Record ingestion status, file size, and UTC timestamp for a dataset key."""
    size_mb = round(file_path.stat().st_size / (1024 * 1024), 2) if file_path.exists() else 0.0
    record = {
        "status": status,
        "file_path": str(file_path),
        "file_size_mb": size_mb,
        "ingested_at": datetime.now(timezone.utc).isoformat(),
    }
    if extra:
        record.update(extra)

    metadata[key] = record
    save_metadata(metadata_path, metadata)


def download_file(
    url: str, 
    output_path: Path, 
    metadata: Dict[str, dict],
    metadata_path: Path,
    meta_key: str,
    extra_meta: dict | None = None,
    chunk_size: int = 8192,
 ) -> None:
    """
    Stream-download a binary file (e.g., Parquet or CSV) to disk.
    Skips download if the target file already exists (idempotent).
    """
    existing_entry = metadata.get(meta_key)
    if existing_entry and existing_entry.get("status") == "SUCCESS" and output_path.exists():
        logger.info("Skipping already ingested file [%s]: %s", meta_key, output_path)
        return

    output_path.parent.mkdir(parents=True, exist_ok=True)
    logger.info("Downloading: %s -> %s", url, output_path)

    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/120.0.0.0 Safari/537.36"
        )
    }

    try:
        with requests.get(url, headers=headers, stream=True, timeout=120) as response:
            if response.status_code == 403:
                logger.warning("Received 403 from requests for [%s], falling back to curl...", meta_key)
                subprocess.run(
                    ["curl", "-fL", "-o", str(output_path), url],
                    check=True,
                )
            else:
                response.raise_for_status()
                with open(output_path, "wb") as file:
                    for chunk in response.iter_content(chunk_size=chunk_size):
                        if chunk:
                            file.write(chunk)
        update_metadata(metadata, metadata_path, meta_key, "SUCCESS", output_path, extra_meta)
        logger.info("Saved and tracked successfully [%s]: %s", meta_key, output_path)
    except Exception as exc:
        update_metadata(
            metadata,
            metadata_path,
            meta_key,
            "FAILED",
            output_path,
            {**(extra_meta or {}), "error": str(exc)},
        )
        logger.error("Failed to download [%s]: %s", meta_key, exc)
        raise

def download_tlc_trips(
    config: dict, 
    bronze_dir: Path,
    metadata: Dict[str, dict],
    metadata_path: Path,
) -> None:
    """ Download NYC TLC trip Parquet files for configured services and months."""
    base_url = config["sources"]["nyc_tlc_base_url"]
    year = config["ingestion"]["year"]
    months: List[int] = config["ingestion"]["months"]
    services: List[str] = config["ingestion"]["service_types"]

    for service in services:
        for month in months:
            filename = f"{service}_tripdata_{year}-{month:02d}.parquet"
            url = f"{base_url}/{filename}"
            output_path = bronze_dir / "tlc" / service / f"year={year}" / filename
            meta_key = f"{service}_{year}_{month:02d}"
            extra_meta = {"service_type": service, "year": year, "month": month}
            download_file(url, output_path, metadata, metadata_path, meta_key, extra_meta)

def download_taxi_zones(
    config: dict, 
    bronze_dir: Path,
    metadata: Dict[str, dict],
    metadata_path: Path,
) -> None:
    """Download the static taxi_zone_lookup.csv mapping table."""
    url = config["sources"]["taxi_zone_lookup_url"]
    output_path = bronze_dir / "reference" / "taxi_zone_lookup.csv"
    download_file(url, output_path, metadata, metadata_path, "taxi_zone_lookup")

def download_weather_data(
    config: dict, bronze_dir: Path,
    metadata: Dict[str, dict],
    metadata_path: Path,
) -> None:
    """Fetch historical hourly weather data from Open-Meteo Archive API."""
    year = config["ingestion"]["year"]
    months: List[int] = config["ingestion"]["months"]
    first_month, last_month = min(months), max(months)
    last_day = calendar.monthrange(year, last_month)[1]

    start_date = f"{year}-{first_month:02d}-01"
    end_date = f"{year}-{last_month:02d}-{last_day:02d}"
    meta_key = f"weather_{year}_{first_month:02d}_{last_month:02d}"
    output_path = bronze_dir / "weather" / f"nyc_{meta_key}.json"

    existing_entry = metadata.get(meta_key)
    if existing_entry and existing_entry.get("status") == "SUCCESS" and output_path.exists():
        logger.info("Skipping already ingested weather file [%s]: %s", meta_key, output_path)
        return 

    params = {
        "latitude": config["weather"]["latitude"],
        "longitude": config["weather"]["longitude"],
        "start_date": start_date,
        "end_date": end_date,
        "hourly": ",".join(config["weather"]["hourly_variables"]),
        "timezone": config["project"]["timezone"],
    }

    output_path.parent.mkdir(parents=True, exist_ok=True)
    logger.info("Fetching Open-Meteo weather data (%s to %s)...", start_date, end_date)
    response = requests.get(config["sources"]["open_meteo_url"], params=params, timeout=60)
    response.raise_for_status()

    with open(output_path, "w", encoding="utf-8") as file:
        json.dump(response.json(), file, indent=2)

    update_metadata(
        metadata,
        metadata_path,
        meta_key,
        "SUCCESS",
        output_path,
        {"start_date": start_date, "end_date": end_date},
    )
    logger.info("Saved and tracked weather JSON [%s]: %s", meta_key, output_path)

def download_holidays(
    config: dict, 
    bronze_dir: Path,
    metadata: Dict[str, dict],
    metadata_path: Path,
) -> None:
    """Fetch public holidays from Nager.date API for the configured year."""
    year = config["ingestion"]["year"]
    country_code = config["holidays"]["country_code"]
    meta_key = f"holidays_{country_code.lower()}_{year}"
    url = f"{config['sources']['nager_data_base_url']}/{year}/{country_code}"
    output_path = bronze_dir / "holidays" / f"us_holidays_{year}.json"

    existing_entry = metadata.get(meta_key)
    if existing_entry and existing_entry.get("status") == "SUCCESS" and output_path.exists():
        logger.info("Skipping already ingested holidays file [%s]: %s", meta_key, output_path)
        return

    output_path.parent.mkdir(parents=True, exist_ok=True)
    logger.info("Fetching public holidays from Nager.date for %s (%s)...", year, country_code)
    response = requests.get(url, timeout=60)
    response.raise_for_status()

    with open(output_path, "w", encoding="utf-8") as file:
        json.dump(response.json(), file, indent=2)

    update_metadata(
        metadata,
        metadata_path,
        meta_key,
        "SUCCESS",
        output_path,
        {"year": year, "country_code": country_code},
    )
    logger.info("Saved and tracked holidays JSON [%s]: %s", meta_key, output_path)

def main() -> None:
    """Orchestrate Bronze Layer data ingestion."""
    config = load_config()
    bronze_dir = Path(config["paths"]["bronze_dir"])
    metadata_path = Path(config["paths"]["metadata_file"])
    metadata = load_metadata(metadata_path)

    logger.info("Starting Bronze Layer ingestion for year %s...", config["ingestion"]["year"])
    download_taxi_zones(config, bronze_dir, metadata, metadata_path)
    download_weather_data(config, bronze_dir, metadata, metadata_path)
    download_holidays(config, bronze_dir, metadata, metadata_path)
    download_tlc_trips(config, bronze_dir, metadata, metadata_path)
    logger.info("Bronze Layer Ingestion completed. Metadata saved to %s", metadata_path)

if __name__ == "__main__":
    main()