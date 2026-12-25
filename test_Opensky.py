import json, os, requests

path = "credentials.json"
print("credentials.json size:", os.path.getsize(path), "bytes")

raw = open(path, encoding="utf-8-sig").read()
try:
    cred = json.loads(raw)
except json.JSONDecodeError:
    raise SystemExit("credentials.json khali hai ya JSON format galat hai. Dobara download karke save karein.")
print("keys in file:", list(cred.keys()))

cid = cred.get("clientId") or cred.get("client_id")
secret = cred.get("clientSecret") or cred.get("client_secret")
if not cid or not secret:
    raise SystemExit("client id ya secret file mein nahi mila. Upar ki keys dekhein.")

TOKEN_URL = "https://auth.opensky-network.org/auth/realms/opensky-network/protocol/openid-connect/token"
r = requests.post(TOKEN_URL, data={"grant_type": "client_credentials",
                                   "client_id": cid, "client_secret": secret}, timeout=30)
print("Token status:", r.status_code)
if r.status_code != 200:
    print(r.text[:300])
    raise SystemExit("Token nahi mila")
token = r.json()["access_token"]

resp = requests.get("https://opensky-network.org/api/states/all",
    params=dict(lamin=23.3, lomin=60.5, lamax=37.5, lomax=78.0),
    headers={"Authorization": f"Bearer {token}"}, timeout=30)
print("States status:", resp.status_code)
if resp.status_code != 200:
    print(resp.text[:300])
    raise SystemExit("States nahi mile")
data = resp.json()

os.makedirs("sample_responses", exist_ok=True)
json.dump(data, open("sample_responses/opensky.json", "w"), indent=2)

states = data.get("states") or []
print(len(states), "aircraft")
print(json.dumps(states[0]) if states else "no aircraft")