from datetime import timedelta


def resolve_process_date(logical_date, today):

    process_dt = logical_date - timedelta(days=1)

    data_date = process_dt.strftime("%Y-%m-%d")
    if process_dt.date() >= today:
        raise ValueError(
            f"Data date {data_date} is today or in the future (today UTC: {today}). "
            "Only complete past days can be processed."
        )

    return data_date
