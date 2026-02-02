import os
import uuid
import time
import requests
import boto3
from fastapi import FastAPI, BackgroundTasks, HTTPException, Request, Form
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel
from typing import List, Dict
from boto3.s3.transfer import TransferConfig
from dotenv import load_dotenv

load_dotenv()

app = FastAPI(title="Rapidgator to S3 Porter")

# Setup static and templates
app.mount("/static", StaticFiles(directory="static"), name="static")
templates = Jinja2Templates(directory="templates")

# In-memory storage for task status
# In production, use Redis or a database
tasks_status: Dict[str, Dict] = {}

# S3 Config Service Simulation (as requested by user)
class S3Service:
    def get_s3_config(self):
        return {
            "available": True,
            "bucket": os.getenv("S3_BUCKET_NAME", "your-bucket-name"),
            "region": os.getenv("AWS_REGION", "us-east-1"),
            "base_url": os.getenv("S3_BASE_URL", "https://s3.amazonaws.com")
        }
    
    def check_s3_connection(self):
        try:
            s3 = boto3.client(
                's3',
                aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
                aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
                region_name=os.getenv("AWS_REGION", "us-east-1")
            )
            s3.list_buckets()
            return True, None
        except Exception as e:
            return False, str(e)

s3_service = S3Service()

# --- Helpers ---

def rapidgator_login():
    user = os.getenv("RAPIDGATOR_USERNAME")
    password = os.getenv("RAPIDGATOR_PASSWORD")
    url = "https://rapidgator.net/api/user/login"
    params = {'username': user, 'password': password}
    try:
        response = requests.get(url, params=params)
        data = response.json()
        if data.get('response', {}).get('session_id'):
            return data['response']['session_id']
    except:
        return None
    return None

def get_download_link(sid, file_url):
    url = "https://rapidgator.net/api/file/download"
    params = {'sid': sid, 'url': file_url.strip()}
    try:
        resp = requests.get(url, params=params)
        data = resp.json()
        resp_obj = data.get('response', {})
        d_url = resp_obj.get('download_url') or resp_obj.get('url')
        wait_time = resp_obj.get('wait_time') or resp_obj.get('delay')
        
        if wait_time and not d_url: return "WAIT", wait_time
        if d_url: return "OK", d_url
        
        error = resp_obj.get('description') or resp_obj.get('details') or data.get('error') or "Unknown error"
        return "ERROR", error
    except Exception as e:
        return "ERROR", str(e)

def process_transfer(task_id: str, links: List[str]):
    tasks_status[task_id]["status"] = "Starting..."
    
    sid = rapidgator_login()
    if not sid:
        tasks_status[task_id]["status"] = "Failed"
        tasks_status[task_id]["error"] = "Rapidgator login failed. Check credentials."
        return

    s3_config = s3_service.get_s3_config()
    bucket_name = s3_config["bucket"]
    region = s3_config["region"]

    s3_client = boto3.client(
        's3',
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
        region_name=region
    )

    for index, link in enumerate(links):
        if not link.strip(): continue
        
        filename = link.split('/')[-1].split('?')[0] or f"file_{int(time.time())}.rar"
        tasks_status[task_id]["current_file"] = filename
        tasks_status[task_id]["status"] = f"Processing {index+1}/{len(links)}"

        status, result = get_download_link(sid, link)

        if status == "WAIT":
            tasks_status[task_id]["status"] = f"Waiting {result}s for {filename}..."
            time.sleep(int(result) + 2)
            status, result = get_download_link(sid, link)

        if status == "OK":
            try:
                tasks_status[task_id]["status"] = f"Downloading {filename}..."
                local_path = f"/tmp/{filename}"
                
                # Create tmp dir if not exists (Railway has /tmp by default)
                if not os.path.exists("/tmp"):
                    os.makedirs("/tmp")

                with requests.get(result, stream=True) as r:
                    r.raise_for_status()
                    with open(local_path, 'wb') as f:
                        for chunk in r.iter_content(chunk_size=1024*1024): # 1MB chunks
                            f.write(chunk)
                
                tasks_status[task_id]["status"] = f"Uploading {filename} to S3..."
                s3_client.upload_file(local_path, bucket_name, filename)
                
                if os.path.exists(local_path):
                    os.remove(local_path)
                
                tasks_status[task_id]["completed"].append(filename)
            except Exception as e:
                tasks_status[task_id]["logs"].append(f"Error with {filename}: {str(e)}")
        else:
            tasks_status[task_id]["logs"].append(f"Failed to get link for {filename}: {result}")

        tasks_status[task_id]["progress"] = int(((index + 1) / len(links)) * 100)

    tasks_status[task_id]["status"] = "Completed"
    tasks_status[task_id]["current_file"] = "None"

# --- Endpoints ---

@app.get("/", response_class=HTMLResponse)
async def home(request: Request):
    return templates.TemplateResponse("index.html", {"request": request})

@app.post("/transfer")
async def start_transfer(background_tasks: BackgroundTasks, links: str = Form(...)):
    links_list = [l.strip() for l in links.split('\n') if l.strip()]
    if not links_list:
        return JSONResponse({"error": "No links provided"}, status_code=400)
    
    task_id = str(uuid.uuid4())
    tasks_status[task_id] = {
        "status": "Queued",
        "progress": 0,
        "total": len(links_list),
        "completed": [],
        "current_file": "None",
        "logs": [],
        "error": None
    }
    
    background_tasks.add_task(process_transfer, task_id, links_list)
    return {"task_id": task_id}

@app.get("/status/{task_id}")
async def get_status(task_id: str):
    if task_id not in tasks_status:
        raise HTTPException(status_code=404, detail="Task not found")
    return tasks_status[task_id]

@app.get("/config-check")
async def config_check():
    connected, error = s3_service.check_s3_connection()
    config = s3_service.get_s3_config()
    return {
        "success": connected,
        "available": config["available"],
        "connected": connected,
        "config": {
            "bucket": config["bucket"],
            "region": config["region"],
            "base_url": config["base_url"]
        },
        "error": error
    }

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
