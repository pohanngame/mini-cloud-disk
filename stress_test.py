#!/usr/bin/env python3
"""
Cloud Disk Stress Test
Tests chunked upload performance with multi-threaded concurrent requests.
"""

import os
import sys
import time
import hashlib
import tempfile
import requests
from concurrent.futures import ThreadPoolExecutor, as_completed

BASE_URL = "http://localhost:8080"
CHUNK_SIZE = 5 * 1024 * 1024  # 5MB chunks
FILE_SIZE = 100 * 1024 * 1024  # 100MB test file
MAX_WORKERS = 8


def generate_test_file(size: int) -> str:
    """Create a temporary test file of specified size."""
    fd, path = tempfile.mkstemp(suffix=".bin")
    with os.fdopen(fd, "wb") as f:
        f.write(os.urandom(size))
    return path


def calculate_md5(filepath: str) -> str:
    """Calculate MD5 hash of file."""
    md5 = hashlib.md5()
    with open(filepath, "rb") as f:
        for chunk in iter(lambda: f.read(8192), b""):
            md5.update(chunk)
    return md5.hexdigest()


def split_file(filepath: str, chunk_size: int):
    """Split file into chunks, yield (index, chunk_bytes)."""
    index = 0
    with open(filepath, "rb") as f:
        while True:
            data = f.read(chunk_size)
            if not data:
                break
            yield index, data
            index += 1


def upload_chunk(args):
    """Upload a single chunk. Returns (index, success, elapsed_ms, detail)."""
    index, chunk_data, file_md5 = args
    start = time.time()
    try:
        resp = requests.post(
            f"{BASE_URL}/file/upload/chunk",
            files={"chunk": ("chunk", chunk_data, "application/octet-stream")},
            data={"fileMd5": file_md5, "chunkIndex": index},
            timeout=60,
        )
        elapsed = (time.time() - start) * 1000
        detail = f"HTTP {resp.status_code}: {resp.text[:200]}" if resp.status_code != 200 else ""
        return index, resp.status_code == 200, elapsed, detail
    except Exception as e:
        elapsed = (time.time() - start) * 1000
        return index, False, elapsed, str(e)


def run_stress_test():
    print("=" * 60)
    print("Cloud Disk Stress Test")
    print(f"File size: {FILE_SIZE // (1024*1024)} MB | Chunk size: {CHUNK_SIZE // (1024*1024)} MB")
    print(f"Concurrent workers: {MAX_WORKERS}")
    print("=" * 60)

    # Step 1: Generate test file
    print("\n[1/4] Generating 100MB test file...")
    test_file = generate_test_file(FILE_SIZE)
    file_md5 = calculate_md5(test_file)
    total_chunks = (FILE_SIZE + CHUNK_SIZE - 1) // CHUNK_SIZE
    print(f"  MD5: {file_md5}")
    print(f"  Chunks: {total_chunks}")

    # Step 2: Check instant upload
    print("\n[2/4] Checking instant upload...")
    resp = requests.post(f"{BASE_URL}/file/check", params={"fileMd5": file_md5})
    check_result = resp.json()
    print(f"  File exists: {check_result.get('exists', False)}")
    if check_result.get("exists"):
        print("  -> File already uploaded (instant upload works!)")
        os.unlink(test_file)
        return

    # Step 3: Multi-threaded chunk upload
    print(f"\n[3/4] Uploading {total_chunks} chunks with {MAX_WORKERS} workers...")
    chunks = list(split_file(test_file, CHUNK_SIZE))
    tasks = [(i, data, file_md5) for i, data in chunks]

    results = []
    start_time = time.time()
    success_count = 0
    fail_count = 0

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = {executor.submit(upload_chunk, task): task[0] for task in tasks}
        for future in as_completed(futures):
            idx, success, elapsed_ms, detail = future.result()
            results.append((idx, success, elapsed_ms))
            if success:
                success_count += 1
                status = "OK"
            else:
                fail_count += 1
                status = "FAIL"
            suffix = f" | {detail}" if detail else ""
            print(f"  Chunk {idx:>3d}: {status} ({elapsed_ms:.0f}ms){suffix}")

    upload_total_time = time.time() - start_time

    # Step 4: Merge
    print(f"\n[4/4] Merging chunks...")
    merge_start = time.time()
    resp = requests.post(
        f"{BASE_URL}/file/merge",
        json={
            "fileMd5": file_md5,
            "fileName": "stress_test_100mb.bin",
            "fileSize": FILE_SIZE,
            "totalChunks": total_chunks,
        },
        timeout=120,
    )
    merge_time = (time.time() - merge_start) * 1000
    merge_success = resp.status_code == 200
    print(f"  Merge: {'SUCCESS' if merge_success else 'FAIL'} ({merge_time:.0f}ms)")

    # Cleanup
    os.unlink(test_file)

    # Report
    total_time = upload_total_time * 1000 + merge_time
    throughput = (FILE_SIZE / (1024 * 1024)) / (upload_total_time) if upload_total_time > 0 else 0

    print("\n" + "=" * 60)
    print("PERFORMANCE REPORT")
    print("=" * 60)
    print(f"  Total chunks:        {total_chunks}")
    print(f"  Upload success:      {success_count}/{total_chunks}")
    print(f"  Upload fail:         {fail_count}/{total_chunks}")
    print(f"  Upload time:         {upload_total_time:.2f}s")
    print(f"  Merge time:          {merge_time:.0f}ms")
    print(f"  Total time:          {total_time:.0f}ms")
    print(f"  Throughput:          {throughput:.2f} MB/s")
    print(f"  Merge status:        {'SUCCESS' if merge_success else 'FAIL'}")
    print(f"  Success rate:        {success_count/total_chunks*100:.1f}%")
    print("=" * 60)

    # Verify via instant upload check
    resp = requests.post(f"{BASE_URL}/file/check", params={"fileMd5": file_md5})
    verify = resp.json()
    print(f"\n  Post-merge verify:   {'PASS (instant upload detected)' if verify.get('exists') else 'FAIL'}")


if __name__ == "__main__":
    run_stress_test()
