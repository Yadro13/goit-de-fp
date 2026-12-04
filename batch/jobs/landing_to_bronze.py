from pathlib import Path
from shutil import copyfileobj
from tempfile import NamedTemporaryFile

import requests

from common import LAKE, TABLES, show_events, start_spark, write_parquet


SOURCE = "https://ftp.goit.study/neoversity"


def download_csv(table):
    folder = LAKE / "landing"
    folder.mkdir(parents=True, exist_ok=True)
    target = folder / f"{table}.csv"
    staging_path = None
    try:
        with requests.get(f"{SOURCE}/{target.name}", stream=True, timeout=(15, 120)) as response:
            response.raise_for_status()
            with NamedTemporaryFile(dir=folder, delete=False) as staging:
                staging_path = Path(staging.name)
                response.raw.decode_content = True
                copyfileobj(response.raw, staging)
        staging_path.replace(target)
    finally:
        if staging_path is not None:
            staging_path.unlink(missing_ok=True)
    print(f"LANDING {target.name}: {target.stat().st_size} bytes", flush=True)
    return target


def main():
    spark = start_spark("Olympics-Landing-to-Bronze")
    try:
        for table in TABLES:
            source = download_csv(table)
            # Етап 1. Зберігаю оригінальний CSV та читаю його у Spark як Bronze.
            frame = (
                spark.read.option("header", True)
                .option("multiLine", True)
                .option("escape", '"')
                .option("mode", "FAILFAST")
                .csv(str(source))
            )
            saved = write_parquet(frame, "bronze", table)
            if table == "athlete_event_results":
                show_events(saved, "bronze")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
