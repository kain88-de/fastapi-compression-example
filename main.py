import asyncio
import base64
import io
import logging
import os
import time
import zipfile
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Dict, Any

import aiofiles
from fastapi import BackgroundTasks, FastAPI, Request, HTTPException
from pydantic import BaseModel
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa, padding

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Global executors and crypto keys
thread_executor = None
process_executor = None
zip_cache = {}
private_key = None
public_key = None


def generate_key_pair():
    """Generate RSA key pair for signing."""
    private_key = rsa.generate_private_key(
        public_exponent=65537,
        key_size=2048,
    )
    public_key = private_key.public_key()
    return private_key, public_key


def sign_data(data: bytes, private_key) -> str:
    """Sign data with private key and return base64 encoded signature."""
    signature = private_key.sign(
        data,
        padding.PSS(
            mgf=padding.MGF1(hashes.SHA256()), salt_length=padding.PSS.MAX_LENGTH
        ),
        hashes.SHA256(),
    )
    return base64.b64encode(signature).decode("utf-8")


def verify_signature(data: bytes, signature_b64: str, public_key) -> bool:
    """Verify signature with public key."""
    try:
        signature = base64.b64decode(signature_b64)
        public_key.verify(
            signature,
            data,
            padding.PSS(
                mgf=padding.MGF1(hashes.SHA256()), salt_length=padding.PSS.MAX_LENGTH
            ),
            hashes.SHA256(),
        )
        return True
    except Exception:
        return False


@asynccontextmanager
async def lifespan(app: FastAPI):
    global thread_executor, process_executor, private_key, public_key

    # Initialize executors
    thread_executor = ThreadPoolExecutor(max_workers=4)
    process_executor = ProcessPoolExecutor(max_workers=2)

    # Generate key pair
    private_key, public_key = generate_key_pair()
    logger.info("RSA key pair generated for signing")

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
    with zipfile.ZipFile(
        zip_buffer, "w", zipfile.ZIP_DEFLATED, compresslevel=6
    ) as zip_file:
        for relative_path, file_path in files:
            zip_file.write(file_path, relative_path)

    return zip_buffer.getvalue()


def create_zip_chunked(directory_path: str, chunk_size: int = 1024 * 1024) -> bytes:
    """Memory-mapped file processing with chunking."""
    directory = Path(directory_path)
    files = get_files_recursive(directory)

    zip_buffer = io.BytesIO()
    with zipfile.ZipFile(
        zip_buffer, "w", zipfile.ZIP_DEFLATED, compresslevel=6
    ) as zip_file:
        for relative_path, file_path in files:
            with open(file_path, "rb") as f:
                # Read file in chunks to manage memory
                with zip_file.open(relative_path, "w") as zf:
                    while chunk := f.read(chunk_size):
                        zf.write(chunk)

    return zip_buffer.getvalue()


# Approach 1: ThreadPoolExecutor with zipfile
@app.get("/compress/threadpool")
async def compress_threadpool() -> Dict[str, Any]:
    """Approach 1: Use ThreadPoolExecutor for non-blocking compression."""
    config_dir = "/home/max/work/checkmk/experiments/offload-task/config-large"

    loop = asyncio.get_event_loop()
    zip_data = await loop.run_in_executor(thread_executor, create_zip_sync, config_dir)

    base64_data = base64.b64encode(zip_data).decode("utf-8")
    signature = sign_data(zip_data, private_key)

    return {
        "method": "threadpool",
        "size_bytes": len(zip_data),
        "size_base64": len(base64_data),
        "compressed_data": base64_data,
        "signature": signature,
    }


# Approach 2: ProcessPoolExecutor with zipfile
@app.get("/compress/processpool")
async def compress_processpool() -> Dict[str, Any]:
    """Approach 2: Use ProcessPoolExecutor for CPU-intensive compression."""
    config_dir = "/home/max/work/checkmk/experiments/offload-task/config-large"

    loop = asyncio.get_event_loop()
    zip_data = await loop.run_in_executor(process_executor, create_zip_sync, config_dir)

    base64_data = base64.b64encode(zip_data).decode("utf-8")
    signature = sign_data(zip_data, private_key)

    return {
        "method": "processpool",
        "size_bytes": len(zip_data),
        "size_base64": len(base64_data),
        "compressed_data": base64_data,
        "signature": signature,
    }


# Approach 3: Async with in-memory processing
@app.get("/compress/streaming")
async def compress_streaming() -> Dict[str, Any]:
    """Approach 3: Async in-memory zip creation."""
    config_dir = Path("/home/max/work/checkmk/experiments/offload-task/config-large")

    loop = asyncio.get_event_loop()

    def create_zip_in_memory():
        files = get_files_recursive(config_dir)
        zip_buffer = io.BytesIO()

        with zipfile.ZipFile(
            zip_buffer, "w", zipfile.ZIP_DEFLATED, compresslevel=6
        ) as zip_file:
            for relative_path, file_path in files:
                zip_file.write(file_path, relative_path)

        return zip_buffer.getvalue()

    # Run zip creation in thread executor
    zip_data = await loop.run_in_executor(thread_executor, create_zip_in_memory)
    base64_data = base64.b64encode(zip_data).decode("utf-8")
    signature = sign_data(zip_data, private_key)

    return {
        "method": "streaming",
        "size_bytes": len(zip_data),
        "size_base64": len(base64_data),
        "compressed_data": base64_data,
        "signature": signature,
    }


# Approach 4: Background task with file caching
def create_cached_zip(cache_key: str, directory_path: str):
    """Background task to create and cache zip file."""
    zip_data = create_zip_sync(directory_path)
    base64_data = base64.b64encode(zip_data).decode("utf-8")
    signature = sign_data(zip_data, private_key)
    zip_cache[cache_key] = {
        "data": zip_data,
        "base64_data": base64_data,
        "signature": signature,
        "created_at": time.time(),
    }


@app.get("/compress/background")
async def compress_background(background_tasks: BackgroundTasks) -> Dict[str, Any]:
    """Approach 4: Background task with caching."""
    config_dir = "/home/max/work/checkmk/experiments/offload-task/config-large"
    cache_key = f"config_zip_{int(time.time() // 3600)}"  # Cache for 1 hour

    # Check if cached version exists
    if cache_key in zip_cache:
        cached = zip_cache[cache_key]
        if time.time() - cached["created_at"] < 3600:  # 1 hour cache
            return {
                "method": "background_cached",
                "size_bytes": len(cached["data"]),
                "size_base64": len(cached["base64_data"]),
                "compressed_data": cached["base64_data"],
                "signature": cached["signature"],
                "cached": True,
            }

    # Create zip in background and return immediately for first request
    if cache_key not in zip_cache:
        background_tasks.add_task(create_cached_zip, cache_key, config_dir)
        return {
            "method": "background",
            "message": "Compression started in background. Please try again in a moment.",
            "cached": False,
        }

    # Return cached result (fallback)
    cached = zip_cache[cache_key]
    return {
        "method": "background_ready",
        "size_bytes": len(cached["data"]),
        "size_base64": len(cached["base64_data"]),
        "compressed_data": cached["base64_data"],
        "signature": cached["signature"],
        "cached": True,
    }


# Approach 5: Memory-mapped files with chunked processing
@app.get("/compress/chunked")
async def compress_chunked() -> Dict[str, Any]:
    """Approach 5: Memory-mapped files with chunked processing."""
    config_dir = "/home/max/work/checkmk/experiments/offload-task/config-large"

    loop = asyncio.get_event_loop()
    zip_data = await loop.run_in_executor(
        thread_executor, create_zip_chunked, config_dir
    )

    base64_data = base64.b64encode(zip_data).decode("utf-8")
    signature = sign_data(zip_data, private_key)

    return {
        "method": "chunked",
        "size_bytes": len(zip_data),
        "size_base64": len(base64_data),
        "compressed_data": base64_data,
        "signature": signature,
    }


# Pydantic models for verification
class VerifySignatureRequest(BaseModel):
    compressed_data: str  # base64 encoded zip data
    signature: str  # base64 encoded signature


@app.get("/public-key")
def get_public_key():
    """Get the public key for signature verification."""
    public_key_pem = public_key.public_key_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PublicFormat.SubjectPublicKeyInfo,
    )
    return {
        "public_key_pem": public_key_pem.decode("utf-8"),
        "algorithm": "RSA-2048 with PSS padding and SHA-256",
    }


@app.post("/verify-signature")
def verify_signature_endpoint(request: VerifySignatureRequest):
    """Verify the signature of compressed data."""
    try:
        # Decode the compressed data
        zip_data = base64.b64decode(request.compressed_data)

        # Verify the signature
        is_valid = verify_signature(zip_data, request.signature, public_key)

        return {
            "valid": is_valid,
            "message": "Signature is valid" if is_valid else "Signature is invalid",
        }
    except Exception as e:
        raise HTTPException(status_code=400, detail=f"Verification failed: {str(e)}")


@app.get("/")
def read_root():
    return {
        "message": "Config Compression API - Signed Base64 JSON Response",
        "endpoints": {
            "/compress/threadpool": "ThreadPoolExecutor approach",
            "/compress/processpool": "ProcessPoolExecutor approach",
            "/compress/streaming": "Async in-memory approach",
            "/compress/background": "Background task with caching approach",
            "/compress/chunked": "Memory-mapped chunked processing approach",
            "/public-key": "Get public key for signature verification",
            "/verify-signature": "Verify signature of compressed data",
        },
        "response_format": {
            "method": "compression method used",
            "size_bytes": "original zip size in bytes",
            "size_base64": "base64 encoded size",
            "compressed_data": "base64 encoded zip file",
            "signature": "RSA signature of the zip data (base64 encoded)",
        },
        "verification": {
            "algorithm": "RSA-2048 with PSS padding and SHA-256",
            "public_key_endpoint": "/public-key",
            "verify_endpoint": "/verify-signature",
        },
    }


@app.get("/health")
def health_check():
    return {"status": "healthy"}


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=9999)
