import json
import boto3
import requests
import os


base_url = "https://dummyjson.com/"
endpoint = ["products","users", "carts"]
dir = "/home/dinesh/data-engineering-project/aws-batch-lakehouse/data"
sample_size = 100

for ep in endpoint:
    print(f"Extracting data for endpoint: {ep}")
    url = f"{base_url}{ep}?limit={sample_size}&skip=0"
    response = requests.get(url, timeout=10)
    response.raise_for_status()
    data = response.json()
    results = data[ep]
    
    folder = f"{dir}/{ep}"
    os.makedirs(folder, exist_ok=True)
    file_path = f"{folder}/{ep}_sample.json"
    
    with open(file_path, 'w') as f:
        json.dump(results, f, indent=4)
    print(f"Data for endpoint {ep} with {len(results)} records saved to {file_path}")