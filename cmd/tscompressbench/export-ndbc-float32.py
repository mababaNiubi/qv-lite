"""Export the NDBC Float32 observations as exact widened values for the Go probe."""

import argparse
import csv
from datetime import datetime, timezone

from netCDF4 import Dataset
from numpy.ma import is_masked


def export(source, target):
    fields = ("sea_surface_temperature", "air_pressure", "wind_spd")
    with Dataset(source) as data, open(target, "w", encoding="utf-8", newline="") as out:
        clock = data.variables["time"]
        if clock.units != "seconds since 1970-01-01 00:00:00 UTC":
            raise ValueError(f"Unexpected timestamp unit {clock.units!r}")
        columns = []
        for field in fields:
            variable = data.variables[field]
            if variable.dtype.kind != "f" or variable.dtype.itemsize != 4:
                raise ValueError(f"{field} is not Float32")
            if {"scale_factor", "add_offset"}.intersection(variable.ncattrs()):
                raise ValueError(f"{field} stores scaled values")
            columns.append(variable[:, 0, 0])
        writer = csv.writer(out)
        writer.writerow(("date", *fields))
        for stamp, *values in zip(clock[:], *columns, strict=True):
            # Widening a stored Float32 to Float64 is exact. repr lets Go recover
            # that Float64, including the sign of zero, without decimal rounding.
            date = datetime.fromtimestamp(int(stamp), timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
            writer.writerow((date, *("" if is_masked(value) else repr(float(value)) for value in values)))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source")
    parser.add_argument("target")
    args = parser.parse_args()
    export(args.source, args.target)
