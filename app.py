from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from datetime import datetime
import boto3
import json

app = FastAPI(title="Data Engineering Ingestion API")

# Define what our incoming streaming data must look like
class DataPayload(BaseModel):
    user_id: str
    event_type: str
    value: float
    location: str

# Initialize the boto3 S3 Client
# It will automatically look for AWS credentials configured on your machine
s3_client = boto3.client('s3')
BUCKET_NAME = "data-eng-ingest-lake-2026" # Change this!

@app.post("/ingest")
async def ingest_data(payload: DataPayload):
    try:
        # Convert our data payload to a JSON string
        data_dict = payload.dict()
        data_dict['received_at'] = datetime.utcnow().isoformat()
        json_data = json.dumps(data_dict)
        
        # Create a time-partitioned file path for S3
        now = datetime.utcnow()
        s3_key = f"events/year={now.year}/month={now.strftime('%m')}/day={now.strftime('%d')}/{now.strftime('%H%M%S')}_{payload.user_id}.json"
        
        # Upload directly to the AWS S3 Data Lake
        s3_client.put_object(
            Bucket=BUCKET_NAME,
            Key=s3_key,
            Body=json_data,
            ContentType='application/json'
        )
        
        return {"status": "success", "s3_path": s3_key}
        
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)