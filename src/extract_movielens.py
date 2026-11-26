import csv
from datetime import datetime, timezone
import io
import json
from pathlib import Path
import re
import zipfile
import boto3
import requests

MOVIELENS_URL = "https://files.grouplens.org/datasets/movielens/ml-latest-small.zip"
BUCKET_BRONZE = "streaming-s3-bronze"
AWS_REGION = "us-east-1"


def download_movielens_zip(url: str) -> zipfile.ZipFile:
    print(f"Baixando dataset oficial MovieLens de {url}...")
    response = requests.get(url, timeout=60)
    response.raise_for_status()
    return zipfile.ZipFile(io.BytesIO(response.content))


def parse_catalog(zf: zipfile.ZipFile) -> list[dict]:
    catalog_records = []
    year_pattern = re.compile(r"\((\d{4})\)\s*$")

    with zf.open("ml-latest-small/movies.csv") as raw_file:
        reader = csv.DictReader(io.TextIOWrapper(raw_file, encoding="utf-8"))
        for row in reader:
            raw_title = row["title"].strip()
            match = year_pattern.search(raw_title)
            release_year = int(match.group(1)) if match else None
            clean_title = (
                year_pattern.sub("", raw_title).strip() if match else raw_title
            )
            genres = (
                row["genres"].split("|")
                if row["genres"] != "(no genres listed)"
                else []
            )

            catalog_records.append({
                "title_id": int(row["movieId"]),
                "title": clean_title,
                "release_year": release_year,
                "genres": genres,
            })

    return catalog_records


def parse_sessions(zf: zipfile.ZipFile) -> list[dict]:
    sessions = []

    with zf.open("ml-latest-small/ratings.csv") as raw_file:
        reader = csv.DictReader(io.TextIOWrapper(raw_file, encoding="utf-8"))
        for row in reader:
            ts = int(row["timestamp"])
            dt = datetime.fromtimestamp(ts, tz=timezone.utc)
            user_code = f"U{int(row['userId']):04d}"
            title_id = int(row["movieId"])

            sessions.append({
                "session_id": f"S{row['userId']}_{title_id}_{ts}",
                "user_id": user_code,
                "title_id": title_id,
                "rating": float(row["rating"]),
                "event_timestamp": dt.strftime("%Y-%m-%d %H:%M:%S"),
            })

    return sessions


def parse_tags(zf: zipfile.ZipFile) -> list[dict]:
    tags = []

    with zf.open("ml-latest-small/tags.csv") as raw_file:
        reader = csv.DictReader(io.TextIOWrapper(raw_file, encoding="utf-8"))
        for idx, row in enumerate(reader, start=1):
            ts = int(row["timestamp"])
            dt = datetime.fromtimestamp(ts, tz=timezone.utc)
            user_code = f"U{int(row['userId']):04d}"
            title_id = int(row["movieId"])

            tags.append({
                "tag_id": f"T{idx:05d}",
                "user_id": user_code,
                "title_id": title_id,
                "tag": row["tag"].strip(),
                "event_timestamp": dt.strftime("%Y-%m-%d %H:%M:%S"),
            })

    return tags


def parse_links(zf: zipfile.ZipFile) -> list[dict]:
    links = []

    with zf.open("ml-latest-small/links.csv") as raw_file:
        reader = csv.DictReader(io.TextIOWrapper(raw_file, encoding="utf-8"))
        for row in reader:
            links.append({
                "title_id": int(row["movieId"]),
                "imdb_id": row["imdbId"].strip(),
                "tmdb_id": row["tmdbId"].strip(),
            })

    return links


def write_csv_to_s3(
    s3_client, bucket: str, key: str, fieldnames: list[str], rows: list[dict]
) -> None:
    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=fieldnames)
    writer.writeheader()
    writer.writerows(rows)

    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=buffer.getvalue().encode("utf-8"),
        ContentType="text/csv",
    )
    print(f"Enviado: s3://{bucket}/{key} ({len(rows)} registros)")


def save_local_samples(
    catalog: list[dict],
    sessions: list[dict],
    tags: list[dict],
    links: list[dict],
) -> None:
    raw_dir = Path("data/raw")
    if not raw_dir.exists():
        return

    with (raw_dir / "sample_catalogo_titulos.json").open("w", encoding="utf-8") as f:
        for item in catalog[:50]:
            f.write(json.dumps(item, ensure_ascii=False) + "\n")

    samples = [
        ("sample_sessions.csv", ["session_id", "user_id", "title_id", "rating", "event_timestamp"], sessions[:100]),
        ("sample_tags.csv", ["tag_id", "user_id", "title_id", "tag", "event_timestamp"], tags[:100]),
        ("sample_links.csv", ["title_id", "imdb_id", "tmdb_id"], links[:100]),
    ]
    for filename, fields, rows in samples:
        with (raw_dir / filename).open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fields)
            writer.writeheader()
            writer.writerows(rows)


def upload_to_s3(
    catalog: list[dict],
    sessions: list[dict],
    tags: list[dict],
    links: list[dict],
) -> None:
    s3 = boto3.client("s3", region_name=AWS_REGION)

    catalog_jsonl = "\n".join(
        json.dumps(item, ensure_ascii=False) for item in catalog
    )
    s3.put_object(
        Bucket=BUCKET_BRONZE,
        Key="catalog/catalogo_titulos.json",
        Body=catalog_jsonl.encode("utf-8"),
        ContentType="application/json",
    )
    print(
        f"Enviado: s3://{BUCKET_BRONZE}/catalog/catalogo_titulos.json ({len(catalog)} títulos)"
    )

    write_csv_to_s3(
        s3,
        BUCKET_BRONZE,
        "session/sessions.csv",
        ["session_id", "user_id", "title_id", "rating", "event_timestamp"],
        sessions,
    )
    write_csv_to_s3(
        s3,
        BUCKET_BRONZE,
        "tags/tags.csv",
        ["tag_id", "user_id", "title_id", "tag", "event_timestamp"],
        tags,
    )
    write_csv_to_s3(
        s3,
        BUCKET_BRONZE,
        "links/links.csv",
        ["title_id", "imdb_id", "tmdb_id"],
        links,
    )


if __name__ == "__main__":
    archive = download_movielens_zip(MOVIELENS_URL)
    catalog_data = parse_catalog(archive)
    sessions_data = parse_sessions(archive)
    tags_data = parse_tags(archive)
    links_data = parse_links(archive)

    save_local_samples(catalog_data, sessions_data, tags_data, links_data)
    upload_to_s3(catalog_data, sessions_data, tags_data, links_data)
