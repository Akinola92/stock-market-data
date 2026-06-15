def convert_timestamp(timestamp) -> str:
    """
    Accepts a timestamp and returns a formatted string in the format YYYYMMDDTHHmm.

    Args:
        timestamp: A datetime object or ISO format timestamp string

    Returns:
        Formatted timestamp string in the format YYYYMMDDTHHmm

    Examples:
        convert_timestamp("2026-06-15T14:30:00") -> "20260615T1430"
        convert_timestamp(datetime(2026, 6, 15, 14, 30)) -> "20260615T1430"
    """
    from datetime import datetime
    if isinstance(timestamp, str):
        timestamp = datetime.fromisoformat(timestamp)
    return timestamp.strftime("%Y%m%dT%H%M")



def format_tickers(tickers: str | list[str]) -> str:
    """
    Accepts a single ticker or list of tickers and returns a comma-separated string.
    
    Args:
        tickers: A single ticker string or list of ticker strings
        
    Returns:
        Comma-separated ticker string for use in the API URL
        
    Examples:
        format_tickers("AAPL") -> "AAPL"
        format_tickers(["COIN", "CRYPTO:BTC", "FOREX:USD"]) -> "COIN,CRYPTO:BTC,FOREX:USD"
    """
    if isinstance(tickers, str):
        return tickers.strip()
    elif isinstance(tickers, list):
        return ",".join(t.strip() for t in tickers)
    else:
        raise TypeError(f"tickers must be a str or list, got {type(tickers).__name__}")