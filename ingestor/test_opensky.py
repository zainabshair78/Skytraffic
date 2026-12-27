# Test script: checks the OpenSky login and saves one real response for MOCK_MODE.
# Run it from the project's main folder, because the save path is relative.

import os
import json
import requests
from dotenv import load_dotenv

# Read the OpenSky client ID and secret from the .env file
load_dotenv()

TOKEN_URL = "https://auth.opensky-network.org/auth/realms/opensky-network/protocol/openid-connect/token"
API_URL = "https://opensky-network.org/api/states/all"

# 1. Get a token
r = requests.post(TOKEN_URL, data={
    "grant_type": "client_credentials",
    "client_id": os.getenv("OPENSKY_CLIENT_ID"),
    "client_secret": os.getenv("OPENSKY_CLIENT_SECRET"),
})
print("Token status:", r.status_code)   # 200 means success
token = r.json()["access_token"]

# 2. Ask for planes over Pakistan
box = {"lamin": 23.5, "lomin": 60.9, "lamax": 37.1, "lomax": 77.8}   # map area
resp = requests.get(API_URL, params=box,
                    headers={"Authorization": f"Bearer {token}"})   # send the token
print("API status:", resp.status_code)
print("Credits left:", resp.headers.get("X-Rate-Limit-Remaining"))

# 3. Save the real answer for MOCK_MODE
data = resp.json()
with open("samples/opensky_sample.json", "w") as f:
    json.dump(data, f)
# "or []" avoids an error if OpenSky returns no planes
print("Planes found:", len(data.get("states") or []))
