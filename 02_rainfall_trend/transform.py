import pandas as pd


def clean_rain(raw):
    """Turn the raw API reply (a dictionary) into a clean table."""
    df = pd.DataFrame(raw["daily"])
    df = df.rename(columns={"time": "date", "precipitation_sum": "rain_mm"})
    df["date"] = pd.to_datetime(df["date"])

    df["year"] = df["date"].dt.year
    df["month"] = df["date"].dt.month
    df["is_monsoon"] = df["month"].between(6, 9).astype(int)
    df["is_rainy_day"] = (df["rain_mm"] >= 2.5).astype(int)

    assert df["date"].is_unique, "duplicate dates found"
    assert len(df) == (df["date"].max() - df["date"].min()).days + 1, "missing days in the calendar"
    assert df["rain_mm"].notna().all(), "missing rainfall values"
    assert (df["rain_mm"] >= 0).all(), "negative rainfall found"
    assert df["rain_mm"].max() < 500, "unrealistic daily rainfall"
    return df