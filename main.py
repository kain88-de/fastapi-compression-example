import asyncio
import io
import logging
import os
import time
import zipfile
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Iterator

import aiofiles
from fastapi import BackgroundTasks, FastAPI, Request
from fastapi.responses import StreamingResponse
from stream_zip import stream_zip

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Global executors
thread_executor = None
process_executor = None
zip_cache = {}

@asynccontextmanager
async def lifespan(app: FastAPI):
    global thread_executor, process_executor
    thread_executor = ThreadPoolExecutor(max_workers=4)
    process_executor = ProcessPoolExecutor(max_workers=2)
    yield
    thread_executor.shutdown(wait=True)
    process_executor.shutdown(wait=True)

app = FastAPI(lifespan=lifespan)

@app.middleware("http")
async def add_timer_header(request: Request, call_next):
    start_time = time.perf_counter()
    response = await call_next(request)
    process_time = time.perf_counter() - start_time
    response.headers["X-Process-Time"] = str(round(process_time, 4))

    # Log the timing information
    logger.info(f"{request.method} {request.url.path} - {process_time:.4f}s")

    return response

# Utility functions
def get_files_recursive(directory: Path) -> list[tuple[str, Path]]:
    """Get all files recursively with their relative paths."""
    files = []
    for root, dirs, filenames in os.walk(directory):
        for filename in filenames:
            file_path = Path(root) / filename
            relative_path = file_path.relative_to(directory)
            files.append((str(relative_path), file_path))
    return files

def create_zip_sync(directory_path: str) -> bytes:
    """Synchronous zip creation for ThreadPoolExecutor/ProcessPoolExecutor."""
    directory = Path(directory_path)
    files = get_files_recursive(directory)

    zip_buffer = io.BytesIO()
    with zipfile.ZipFile(zip_buffer, 'w', zipfile.ZIP_DEFLATED, compresslevel=6) as zip_file:
        for relative_path, file_path in files:
            zip_file.write(file_path, relative_path)

    return zip_buffer.getvalue()

def create_zip_chunked(directory_path: str, chunk_size: int = 1024*1024) -> bytes:
    """Memory-mapped file processing with chunking."""
    directory = Path(directory_path)
    files = get_files_recursive(directory)

    zip_buffer = io.BytesIO()
    with zipfile.ZipFile(zip_buffer, 'w', zipfile.ZIP_DEFLATED, compresslevel=6) as zip_file:
        for relative_path, file_path in files:
            with open(file_path, 'rb') as f:
                # Read file in chunks to manage memory
                with zip_file.open(relative_path, 'w') as zf:
                    while chunk := f.read(chunk_size):
                        zf.write(chunk)

    return zip_buffer.getvalue()

# Approach 1: ThreadPoolExecutor with zipfile
@app.get("/compress/threadpool")
async def compress_threadpool():
    """Approach 1: Use ThreadPoolExecutor for non-blocking compression."""
    config_dir = "/home/max/work/checkmk/experiments/offload-task/config-large"

    loop = asyncio.get_event_loop()
    zip_data = await loop.run_in_executor(thread_executor, create_zip_sync, config_dir)

    return StreamingResponse(
        io.BytesIO(zip_data),
        media_type="application/zip",
        headers={"Content-Disposition": "attachment; filename=config-threadpool.zip"}
    )

# Approach 2: ProcessPoolExecutor with zipfile
@app.get("/compress/processpool")
async def compress_processpool():
    """Approach 2: Use ProcessPoolExecutor for CPU-intensive compression."""
    config_dir = "/home/max/work/checkmk/experiments/offload-task/config-large"

    loop = asyncio.get_event_loop()
    zip_data = await loop.run_in_executor(process_executor, create_zip_sync, config_dir)

    return StreamingResponse(
        io.BytesIO(zip_data),
        media_type="application/zip",
        headers={"Content-Disposition": "attachment; filename=config-processpool.zip"}
    )

# Approach 3: Streaming zip - simplified without stream-zip library
async def create_streaming_zip(directory: Path):
    """Create zip using async file operations with chunked streaming."""
    loop = asyncio.get_event_loop()

    def create_zip_in_memory():
        files = get_files_recursive(directory)
        zip_buffer = io.BytesIO()

        with zipfile.ZipFile(zip_buffer, 'w', zipfile.ZIP_DEFLATED, compresslevel=6) as zip_file:
            for relative_path, file_path in files:
                zip_file.write(file_path, relative_path)

        return zip_buffer.getvalue()

    # Run zip creation in thread executor
    zip_data = await loop.run_in_executor(thread_executor, create_zip_in_memory)

    # Stream the zip data in chunks
    chunk_size = 8192
    for i in range(0, len(zip_data), chunk_size):
        yield zip_data[i:i + chunk_size]

@app.get("/compress/streaming")
async def compress_streaming():
    """Approach 3: Streaming zip with chunked response."""
    config_dir = Path("/home/max/work/checkmk/experiments/offload-task/config-large")

    return StreamingResponse(
        create_streaming_zip(config_dir),
        media_type="application/zip",
        headers={"Content-Disposition": "attachment; filename=config-streaming.zip"}
    )

# Approach 4: Background task with file caching
def create_cached_zip(cache_key: str, directory_path: str):
    """Background task to create and cache zip file."""
    zip_data = create_zip_sync(directory_path)
    zip_cache[cache_key] = {
        'data': zip_data,
        'created_at': time.time()
    }

@app.get("/compress/background")
async def compress_background(background_tasks: BackgroundTasks):
    """Approach 4: Background task with caching."""
    config_dir = "/home/max/work/checkmk/experiments/offload-task/config-large"
    cache_key = f"config_zip_{int(time.time() // 3600)}"  # Cache for 1 hour

    # Check if cached version exists
    if cache_key in zip_cache:
        cached = zip_cache[cache_key]
        if time.time() - cached['created_at'] < 3600:  # 1 hour cache
            return StreamingResponse(
                io.BytesIO(cached['data']),
                media_type="application/zip",
                headers={"Content-Disposition": "attachment; filename=config-cached.zip"}
            )

    # Create zip in background and return immediately for first request
    if cache_key not in zip_cache:
        background_tasks.add_task(create_cached_zip, cache_key, config_dir)
        return {"message": "Compression started in background. Please try again in a moment."}

    # Return cached result
    cached = zip_cache[cache_key]
    return StreamingResponse(
        io.BytesIO(cached['data']),
        media_type="application/zip",
        headers={"Content-Disposition": "attachment; filename=config-cached.zip"}
    )

# Approach 5: Memory-mapped files with chunked processing
@app.get("/compress/chunked")
async def compress_chunked():
    """Approach 5: Memory-mapped files with chunked processing."""
    config_dir = "/home/max/work/checkmk/experiments/offload-task/config-large"

    loop = asyncio.get_event_loop()
    zip_data = await loop.run_in_executor(thread_executor, create_zip_chunked, config_dir)

    return StreamingResponse(
        io.BytesIO(zip_data),
        media_type="application/zip",
        headers={"Content-Disposition": "attachment; filename=config-chunked.zip"}
    )

@app.get("/")
def read_root():
    return {
        "message": "Config Compression API",
        "endpoints": {
            "/compress/threadpool": "ThreadPoolExecutor approach",
            "/compress/processpool": "ProcessPoolExecutor approach",
            "/compress/streaming": "Streaming async generator approach",
            "/compress/background": "Background task with caching approach",
            "/compress/chunked": "Memory-mapped chunked processing approach"
        }
    }

@app.get("/health")
def health_check():
    return {"status": "healthy"}

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
