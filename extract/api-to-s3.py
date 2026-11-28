import json
import boto3
import requests
import logging
import os
from dotenv import load_dotenv

load_dotenv()

# 1. Configuration
Bucket_Name = os.getenv("BUCKET_NAME")
Batch_Size = 100
s3_client = boto3.client('s3')

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
log = logging.getLogger()

# 2. Extract data from API
base_url = "https://dummyjson.com/"
endpoint = ["products","users", "carts"]

try:
    for ep in endpoint:
        skip = 0
        batch_number = 1
        fetched = 0
        
        log.info(f"Starting extraction for endpoint: {ep}")
        
        while True:
            url = f"{base_url}{ep}?limit={Batch_Size}&skip={skip}"
            response = requests.get(url, timeout=10)
            response.raise_for_status()        

            data = response.json()
            results = data[ep]
            total = data["total"]

            s3_key = f"Bronze/{ep}/batch_{batch_number}.json"
            s3_client.put_object(Bucket=Bucket_Name, Key=s3_key, Body=json.dumps(results))

            fetched += len(results)              
            log.info(f"{ep} | batch {batch_number} | {len(results)} records | {fetched}/{total} done")

            if fetched >= total or not results:  
                break

            skip += Batch_Size
            batch_number += 1    

        log.info(f"{ep} | COMPLETE | {batch_number} batches | {fetched} records")

except Exception as e:
    log.error(f"Error occurred: {e}")