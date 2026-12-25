import json, os, requests

AIRPORTS = {"OPLA": (31.5216, 74.4036), "OPKC": (24.9065, 67.1608),
            "OPIS": (33.5607, 72.8289), "OPPS": (33.9939, 71.5146),
            "OPQT": (30.2514, 66.9378), "OPMT": (30.2032, 71.4191)}

r = requests.get("https://api.open-meteo.com/v1/forecast", params={
    "latitude": ",".join(str(v[0]) for v in AIRPORTS.values()),
    "longitude": ",".join(str(v[1]) for v in AIRPORTS.values()),
    "current": "temperature_2m,wind_speed_10m,cloud_cover"}, timeout=30)
print("Status:", r.status_code)
data = r.json()

os.makedirs("sample_responses", exist_ok=True)
json.dump(data, open("sample_responses/open_meteo.json", "w"), indent=2)

for code, item in zip(AIRPORTS, data):
    c = item["current"]
    print(code, c["time"], c["temperature_2m"], "C", c["wind_speed_10m"], "km/h", c["cloud_cover"], "%")