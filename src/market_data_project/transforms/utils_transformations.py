def convert_timestamp(timestamp) -> str:
    from datetime import datetime
    if isinstance(timestamp, str):
        timestamp = datetime.fromisoformat(timestamp)
    return timestamp.strftime("%Y%m%dT%H%M")