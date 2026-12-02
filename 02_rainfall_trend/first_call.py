import requests

url = "https://archive-api.open-meteo.com/v1/archive"
params = {
    "latitude": 17.385,
    "longitude": 78.4867,
    "start_date": "1990-01-01",
    "end_date": "2026-12-01",
    "daily": "precipitation_sum",
    "timezone": "Asia/Kolkata",
}

response = requests.get(url, params=params, timeout=60)
print(response.status_code)

data = response.json()
print(data.keys())
print(data["daily"]["time"][:3])
print(data["daily"]["precipitation_sum"][:3])