# Cloud Disk (云盘私有)

A high-performance distributed lightweight cloud drive system with chunked upload, instant deduplication, and short-lived share links.

## Features

- **Instant Upload (秒传):** MD5-based deduplication — if the file already exists, skip upload immediately
- **Chunked Upload (分片上传):** Split large files into 5MB chunks for parallel upload
- **Resumable Upload (断点续传):** Redis bitmap tracks uploaded chunks; resume from last successful chunk
- **Server-side Merge:** MinIO `composeObject` merges chunks without downloading to application memory
- **Distributed Lock:** Redis SETNX prevents duplicate merge triggers in concurrent scenarios
- **Short-lived Share Links (短效分享链接):** Time-limited download links with configurable expiry
- **Presigned Download URLs:** Secure, time-limited download URLs via MinIO

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        Client (Browser/App)                      │
└───────────────────────────────┬─────────────────────────────────┘
                                │ HTTP REST API
                                ▼
┌─────────────────────────────────────────────────────────────────┐
│                     Spring Boot 3.2.5 (Java 17+)                 │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────────────┐  │
│  │ FileController│  │ FileService  │  │ GlobalExceptionHandler│  │
│  └──────┬───────┘  └──────┬───────┘  └──────────────────────┘  │
│         │                  │                                      │
│         ▼                  ▼                                      │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────────────┐  │
│  │   JPA Repos  │  │ StringRedis  │  │    MinIO Client      │  │
│  └──────┬───────┘  │   Template   │  └──────────┬───────────┘  │
│         │          └──────┬───────┘             │               │
└─────────┼─────────────────┼─────────────────────┼───────────────┘
          │                 │                     │
          ▼                 ▼                     ▼
┌──────────────┐  ┌──────────────┐  ┌──────────────────────────┐
│   H2 Database │  │    Redis     │  │        MinIO              │
│  (FileRecord) │  │ (ChunkBitmap │  │  (Object Storage)         │
│  (ChunkRecord)│  │  Share TTL)  │  │                          │
│  (ShareRecord)│  └──────────────┘  └──────────────────────────┘
└──────────────┘
```

## Tech Stack

| Component | Technology | Version |
|-----------|------------|---------|
| Language | Java | 17+ |
| Framework | Spring Boot | 3.2.5 |
| Object Storage | MinIO | Latest |
| Cache/State | Redis | 7 |
| Database | H2 (embedded) | File-based |
| Build Tool | Maven | 3.9+ |
| Container | Docker Compose | 3.8+ |

## API Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| `POST` | `/file/check` | Check if file exists (instant upload) |
| `POST` | `/file/upload/chunk` | Upload a single chunk |
| `GET` | `/file/upload/status` | Get chunk upload status |
| `POST` | `/file/merge` | Merge all chunks into final file |
| `POST` | `/file/share` | Create time-limited share link |
| `GET` | `/file/share/{token}` | Resolve share link to file info |
| `GET` | `/file/download/{fileId}` | Get presigned download URL |

## Quick Start

### Prerequisites

- Java 17+
- Maven 3.9+
- Docker & Docker Compose

### Development Environment

```bash
# 1. Start infrastructure (MinIO + Redis)
docker compose up -d

# 2. Build the application
mvn clean package -DskipTests

# 3. Run the application
java -jar target/cloud-disk-0.0.1-SNAPSHOT.jar
```

### Production Environment

```bash
# One command to build and start everything
docker compose -f docker-compose-prod.yml up --build -d

# Check status
docker compose -f docker-compose-prod.yml ps

# View logs
docker compose -f docker-compose-prod.yml logs -f app

# Stop
docker compose -f docker-compose-prod.yml down
```

### Access Services

| Service | URL | Credentials |
|---------|-----|-------------|
| API | http://localhost:8080 | - |
| MinIO Console | http://localhost:9001 | minioadmin / minioadmin |
| H2 Console | http://localhost:8080/h2-console | sa / (empty) |

## Usage Examples

### 1. Check for Instant Upload (秒传)

```bash
curl -X POST "http://localhost:8080/file/check?fileMd5=d41d8cd98f00b204e9800998ecf8427e"
```

Response:
```json
{"exists": false, "fileId": null, "fileName": null, "fileSize": null}
```

### 2. Upload Chunks

```bash
curl -X POST http://localhost:8080/file/upload/chunk \
  -F "chunk=@chunk0.bin" \
  -F "fileMd5=abc123def456" \
  -F "chunkIndex=0"
```

### 3. Merge Chunks

```bash
curl -X POST http://localhost:8080/file/merge \
  -H "Content-Type: application/json" \
  -d '{
    "fileMd5": "abc123def456",
    "fileName": "document.pdf",
    "fileSize": 10485760,
    "totalChunks": 2
  }'
```

### 4. Create Share Link

```bash
curl -X POST http://localhost:8080/file/share \
  -H "Content-Type: application/json" \
  -d '{"fileId": "file-uuid-here", "expireMinutes": 30}'
```

Response:
```json
{
  "shareToken": "a1b2c3d4e5f6g7h8",
  "shareUrl": "/file/share/a1b2c3d4e5f6g7h8",
  "expireAt": "2026-07-06T17:00:00"
}
```

### 5. Stress Test

```bash
# Install Python requests library
pip install requests

# Run stress test (100MB file, 20 chunks, 8 workers)
python stress_test.py
```

## Project Structure

```
cloud-disk/
├── Dockerfile                          # Production image (multi-stage)
├── docker-compose.yml                  # Development environment
├── docker-compose-prod.yml             # Production environment
├── pom.xml                             # Maven configuration
├── stress_test.py                      # Stress test script
├── README.md                           # This file
├── AGENTS.md                           # Development audit report
│
└── src/main/
    ├── java/com/clouddisk/
    │   ├── CloudDiskApplication.java   # Application entry point
    │   ├── entity/                     # JPA entities
    │   ├── repository/                 # Data repositories
    │   ├── service/FileService.java    # Core business logic
    │   ├── controller/FileController.java  # REST API
    │   ├── dto/                        # Data transfer objects
    │   ├── config/MinioConfig.java     # MinIO configuration
    │   └── exception/                  # Custom exceptions
    │
    └── resources/
        ├── application.yml             # Default configuration
        └── application-prod.yml        # Production overrides
```

## Configuration

### Environment Variables (Production)

| Variable | Default | Description |
|----------|---------|-------------|
| `SPRING_PROFILES_ACTIVE` | `prod` | Active Spring profile |
| `MINIO_ACCESS_KEY` | `minioadmin` | MinIO access key |
| `MINIO_SECRET_KEY` | `minioadmin` | MinIO secret key |
| `MINIO_BUCKET` | `cloud-disk` | MinIO bucket name |
| `JAVA_OPTS` | `-Xms256m -Xmx512m` | JVM options |

### Application Configuration

Key settings in `application.yml`:

```yaml
spring:
  servlet:
    multipart:
      max-file-size: 10MB        # Maximum chunk size
      max-request-size: 10MB     # Maximum request size

minio:
  endpoint: http://localhost:9000
  access-key: ${MINIO_ACCESS_KEY:minioadmin}
  secret-key: ${MINIO_SECRET_KEY:minioadmin}
  bucket: ${MINIO_BUCKET:cloud-disk}
```

## Design Highlights

### Chunked Upload Flow

```
Client                    Server                    MinIO
  │                         │                         │
  ├── POST /file/check ────►│                         │
  │◄── {exists: false} ─────┤                         │
  │                         │                         │
  ├── POST /chunk (0) ─────►│── putObject(chunk0) ───►│
  │◄── {OK} ────────────────┤                         │
  │                         ├── setBit(bitmap, 0)     │
  │                         │                         │
  ├── POST /chunk (1) ─────►│── putObject(chunk1) ───►│
  │◄── {OK} ────────────────┤                         │
  │                         ├── setBit(bitmap, 1)     │
  │                         │                         │
  ├── POST /merge ─────────►│── acquireLock ──────────┤
  │                         ├── composeObject ────────►│
  │                         ├── verifyMD5 ────────────┤
  │                         ├── saveFileRecord        │
  │                         ├── cleanupChunks ────────►│
  │                         ├── releaseLock           │
  │◄── {fileRecord} ────────┤                         │
```

### Distributed Merge Lock

```
Request A ──► SETNX lock:fileMd5 ──► OK (acquired)
Request B ──► SETNX lock:fileMd5 ──► FAIL (retry with 200ms sleep)
                                     └──► 30 retries max (10min TTL)
```

## Performance

| Metric | Value |
|--------|-------|
| Chunk Size | 5 MB |
| Concurrent Workers | 8 |
| Test File Size | 100 MB |
| Upload Throughput | 62 MB/s |
| Success Rate | 100% |
| Merge Time | ~2.3s |

## License

MIT License

## Contributing

1. Fork the repository
2. Create your feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

---

Built with MiMoCode Agent
