"""Select S3 inputs that can overlap a requested backfill window."""

import datetime as dt
from pathlib import PurePosixPath


def select_backfill_sources(fs, kind: str, from_date: dt.date, to_date: dt.date):
    """Return exact-range backfills, relevant daily files, and history files.

    Files with unrecognized names remain eligible, since their contents may
    overlap the requested dates. History file names do not guarantee date bounds.
    """
    bucket = "s3://ibkr-flex-query-files"
    backfill_files = fs.glob(
        f"{bucket}/backfill-files/{from_date}_{to_date}/*/*-{kind}.csv"
    )
    history_candidates = fs.glob(f"{bucket}/history-files/*/*{kind}*.csv")

    daily_files = []
    try:
        daily_folders = fs.ls(f"{bucket}/daily-files", detail=False)
    except FileNotFoundError:
        daily_folders = []
    for folder_path in daily_folders:
        folder = PurePosixPath(folder_path).name
        try:
            day = dt.date.fromisoformat(folder)
            if day.isoformat() != folder:
                raise ValueError("Unrecognized daily folder")
        except ValueError:
            include = True
        else:
            include = from_date <= day <= to_date
        if include:
            daily_files.extend(fs.glob(f"{folder_path}/*/*{kind}.csv"))

    return backfill_files, daily_files, history_candidates
