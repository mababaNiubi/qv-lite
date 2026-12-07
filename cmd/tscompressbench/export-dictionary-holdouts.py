"""Put public USGS observations and Binance bars in the field probe CSV layout."""

import argparse
import csv
import io
import json
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from zipfile import ZipFile


def usgs(source, writer):
    fields = {"00065": "gage_height_ft", "00060": "discharge_cfs"}
    observations = {}
    exported = set()
    document = json.loads(source.read_text(encoding="utf-8"), parse_float=Decimal)
    for series in document["value"]["timeSeries"]:
        variable = series["variable"]
        code = variable["variableCode"][0]["value"]
        if code not in fields:
            continue
        field = fields[code]
        exported.add(field)
        for group in series["values"]:
            for point in group["value"]:
                timestamp = datetime.fromisoformat(point["dateTime"]).astimezone(timezone.utc)
                row = observations.setdefault(timestamp, {})
                value = point["value"]
                if Decimal(value) == variable["noDataValue"]:
                    continue
                if field in row and row[field] != value:
                    raise ValueError(f"conflicting {field} observations at {timestamp}")
                row[field] = value
    if exported != set(fields.values()):
        raise ValueError("USGS download is missing a required parameter")
    writer.writerow(["date", *fields.values()])
    for timestamp, row in sorted(observations.items()):
        writer.writerow([timestamp.strftime("%Y-%m-%d %H:%M:%S"), *(row.get(f, "") for f in fields.values())])


def binance(source, writer):
    writer.writerow(["date", "close", "volume"])
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    # The archive uses milliseconds through 2024 and microseconds from 2025.
    year, month = map(int, source.stem.rsplit("-", 2)[1:])
    first_day = date(year, month, 1)
    with ZipFile(source) as archive, archive.open(source.stem + ".csv") as member:
        for row in csv.reader(io.TextIOWrapper(member, encoding="utf-8", newline="")):
            ticks = int(row[0])
            stamp = epoch + timedelta(microseconds=ticks if year >= 2025 else ticks * 1000)
            if stamp.date().replace(day=1) != first_day:
                raise ValueError(f"unexpected open time in {source.name}: {stamp}")
            writer.writerow([stamp.strftime("%Y-%m-%d %H:%M:%S"), row[4], row[5]])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("format", choices=("usgs", "binance"))
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    export = {"usgs": usgs, "binance": binance}[args.format]
    with args.output.open("w", newline="", encoding="utf-8") as output:
        export(args.source, csv.writer(output))
