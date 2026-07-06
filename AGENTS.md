# AGENTS.md — Multi-Agent Collaborative Development Audit Report

## Project Overview

**Cloud Disk (云盘私有)** — A high-performance distributed lightweight cloud drive system with chunked upload, instant deduplication, and short-lived share links.

**Tech Stack:** Java 17+, Spring Boot 3.2.5, MinIO, Redis, H2 Database, Docker Compose

## Agent Roles & Responsibilities

| Agent | Role | Contributions |
|-------|------|---------------|
| **Build Agent** | Primary executor | Implemented all code changes, ran builds, executed tests |
| **Explore Agent** | Codebase analyst | Inventory of 19 Java source files, gap analysis, deviation detection |
| **Compose Agent** | Orchestrator | Coordinated brainstorm → plan → implement → verify pipeline |
| **Plan Agent** | Design architect | Created 5-task implementation plan with sequential dependencies |

## Development Timeline

### Phase 1: Infrastructure (T1)
- Created `docker-compose.yml` with MinIO (object storage) and Redis (distributed state)
- Configured health checks and named volumes for data persistence

### Phase 2: Scaffolding (T2)
- Spring Boot 3.2.5 project with Jakarta namespace (NOT javax)
- Entity layer: `FileRecord`, `ChunkRecord`, `ShareRecord` with String UUIDs (deviated from plan's Long IDs for flexibility)
- Repository layer: Spring Data JPA with custom query methods
- MinIO configuration bean with environment variable support

### Phase 3: Core APIs (T3)
- **Instant Upload (秒传):** MD5 deduplication via `POST /file/check`
- **Chunked Upload (分片上传):** Redis bitmap tracking with 24-hour TTL
- **Distributed Merge Lock:** Redis SETNX with spin-sleep retry (10min TTL, 200ms interval, 30 retries)
- **Server-side Compose:** MinIO `composeObject` — no data downloaded to Java heap
- **Post-merge MD5 Verification:** Ensures data integrity after merge
- **Short-lived Share Links (短效分享链接):** Dual H2 + Redis storage with TTL expiry
- **Presigned Download URLs:** MinIO 1-hour expiry with HTTP 302 redirect

### Phase 4: Self-Healing Build Verification (T4) ⭐

**Critical Incident & Resolution:**

During T4 verification, a production-impacting bug was discovered: **Spring Boot's default maximum upload size is 1MB**, while our chunk size is 5MB. This caused all chunk uploads to fail with `HTTP 400: Maximum upload size exceeded`.

**Root Cause Analysis:**
- Spring Boot 3.x defaults `spring.servlet.multipart.max-file-size` to 1MB
- Our `FileService` uses 5MB chunks (`CHUNK_SIZE = 5 * 1024 * 1024`)
- The default Tomcat connector rejects any multipart request exceeding 1MB

**Self-Healing Resolution:**
```yaml
# application.yml — Added multipart configuration
spring:
  servlet:
    multipart:
      max-file-size: 10MB
      max-request-size: 10MB
```

**Verification:**
- Pre-fix: 20/20 chunks FAIL (100% failure rate)
- Post-fix: 20/20 chunks OK (100% success rate)
- Throughput: 62 MB/s with 8 concurrent workers

### Phase 5: Stress Test (T5)
- Python `stress_test.py` with multi-threaded concurrent upload
- 100MB test file, 20 chunks, 8 workers
- Results: 100% success, 62 MB/s throughput, merge + instant upload verified

### Phase 6: Production Deployment (T6)
- Multi-stage Dockerfile (Maven build + JRE runtime)
- `docker-compose-prod.yml` with unified `clouddisk-net` bridge network
- `application-prod.yml` for container-specific configuration (localhost → service names)
- Environment variable support for credentials (`MINIO_ACCESS_KEY`, `MINIO_SECRET_KEY`)

## Architecture Decisions

| Decision | Rationale |
|----------|-----------|
| String UUIDs over Long IDs | Better for distributed systems, no sequence contention |
| Redis bitmap for chunk tracking | O(1) check per chunk, memory-efficient for large files |
| Dual H2 + Redis for shares | H2 for persistence, Redis for fast TTL checks |
| Server-side compose over client merge | No data downloaded to Java heap, network-efficient |
| H2 embedded over PostgreSQL | Simplified deployment for single-node setup |

## Files Modified During Self-Healing

| File | Change | Impact |
|------|--------|--------|
| `application.yml` | Added `spring.servlet.multipart.max-file-size: 10MB` | Fixed chunk upload rejection |
| `application.yml` | Added `spring.servlet.multipart.max-request-size: 10MB` | Fixed total request size limit |
| `application.yml` | Added `${MINIO_ACCESS_KEY:minioadmin}` env var support | Production credential injection |

## Lessons Learned

1. **Spring Boot defaults are conservative** — Always configure multipart limits for file upload applications
2. **Docker Desktop proxy isolation** — System proxy settings don't automatically apply to Docker daemon; requires explicit configuration
3. **Mirror registries are essential** — Chinese developers should configure `registry-mirrors` for reliable image pulls
4. **Multi-stage builds save space** — Final JRE image is ~200MB vs ~700MB with full Maven

## Verification Checklist

- [x] All 19 Java source files compile successfully
- [x] Spring Boot application starts in ~18 seconds
- [x] All 7 REST endpoints respond correctly
- [x] 100MB stress test passes with 100% success rate
- [x] Docker production environment starts with `docker compose up --build -d`
- [x] Inter-container communication works via `clouddisk-net`
- [x] Environment variable injection works for production credentials

---

*Report generated by MiMoCode Agent — multi-agent collaborative development session*
