# Cloud Disk (云盘私有) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use compose:subagent (recommended) or compose:execute to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a high-performance distributed lightweight cloud drive system with chunked upload, instant dedup, and short-lived share links.

**Architecture:** Spring Boot 3.x backend with MinIO for object storage, Redis for distributed state (bitmap chunk tracking, distributed locks, TTL-based share expiry), and H2 embedded database for file metadata. Client-side chunking with server-side compose for large files.

**Tech Stack:** Java 17+, Spring Boot 3.x, Maven, MinIO Java SDK, Spring Data Redis (Lettuce), Lombok, H2 Database, Docker Compose, Python 3 (stress test)

## Global Constraints

- Java 17+ required (virtual threads enabled via `spring.threads.virtual.enabled=true`)
- Spring Boot 3.x — Jakarta namespace, NOT javax
- All entity primary keys must use semantic names (`fileId`, `chunkId`), never generic `id`
- MinIO console port: 9001, API port: 9000
- Redis port: 6379
- H2 database for metadata (file records, chunk records, share records)
- Lombok for boilerplate reduction
- Maven wrapper (`mvnw`) for builds
- Docker Compose for infrastructure orchestration

---

## Task 1: Docker Infrastructure (Docker Compose + Health Checks)

**Covers:** T1 (Docker environment orchestration)

**Files:**
- Create: `docker-compose.yml`

**Interfaces:**
- Produces: MinIO at `http://localhost:9000` (API) / `http://localhost:9001` (Console), Redis at `localhost:6379`
- MinIO credentials: `minioadmin` / `minioadmin` (default)
- Bucket `cloud-disk` auto-created via MinIO `mc` init container

- [ ] **Step 1: Create docker-compose.yml**

```yaml
version: "3.8"

services:
  minio:
    image: minio/minio:latest
    container_name: cloud-disk-minio
    ports:
      - "9000:9000"
      - "9001:9001"
    environment:
      MINIO_ROOT_USER: minioadmin
      MINIO_ROOT_PASSWORD: minioadmin
    command: server /data --console-address ":9001"
    volumes:
      - minio-data:/data
    healthcheck:
      test: ["CMD", "mc", "ready", "local"]
      interval: 10s
      timeout: 5s
      retries: 5

  minio-init:
    image: minio/mc:latest
    container_name: cloud-disk-minio-init
    depends_on:
      minio:
        condition: service_healthy
    entrypoint: >
      /bin/sh -c "
        mc alias set local http://minio:9000 minioadmin minioadmin &&
        mc mb --ignore-existing local/cloud-disk &&
        mc anonymous set download local/cloud-disk &&
        echo 'Bucket cloud-disk ready'
      "

  redis:
    image: redis:7-alpine
    container_name: cloud-disk-redis
    ports:
      - "6379:6379"
    volumes:
      - redis-data:/data
    healthcheck:
      test: ["CMD", "redis-cli", "ping"]
      interval: 10s
      timeout: 5s
      retries: 5

volumes:
  minio-data:
  redis-data:
```

- [ ] **Step 2: Start infrastructure and verify health**

```bash
docker compose up -d
```

Expected: Containers start. Run `docker compose ps` — all services should show `healthy` status.

```bash
docker compose ps
docker logs cloud-disk-minio-init
```

Expected init log: `Bucket cloud-disk ready`

- [ ] **Step 3: Verify connectivity**

```bash
# Test MinIO
curl -s http://localhost:9000/minio/health/live

# Test Redis
docker exec cloud-disk-redis redis-cli ping
```

Expected: MinIO returns empty response (healthy), Redis returns `PONG`.

---

## Task 2: Spring Boot Project Scaffolding + Metadata Design

**Covers:** T2 (Spring Boot architecture and metadata design)

**Files:**
- Create: `pom.xml`
- Create: `src/main/resources/application.yml`
- Create: `src/main/java/com/clouddisk/CloudDiskApplication.java`
- Create: `src/main/java/com/clouddisk/entity/FileRecord.java`
- Create: `src/main/java/com/clouddisk/entity/ChunkRecord.java`
- Create: `src/main/java/com/clouddisk/entity/ShareRecord.java`
- Create: `src/main/java/com/clouddisk/repository/FileRecordRepository.java`
- Create: `src/main/java/com/clouddisk/repository/ChunkRecordRepository.java`
- Create: `src/main/java/com/clouddisk/repository/ShareRecordRepository.java`

**Interfaces:**
- Produces: `FileRecord` entity with `fileId` (PK), `fileMd5`, `fileName`, `fileSize`, `storagePath`, `uploadTime`
- Produces: `ChunkRecord` entity with `chunkId` (PK), `fileMd5`, `chunkIndex`, `chunkSize`, `uploadedAt`
- Produces: `ShareRecord` entity with `shareId` (PK), `fileId`, `expireAt`, `createdAt`

- [ ] **Step 1: Create pom.xml**

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <parent>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-parent</artifactId>
        <version>3.2.5</version>
        <relativePath/>
    </parent>

    <groupId>com.clouddisk</groupId>
    <artifactId>cloud-disk</artifactId>
    <version>1.0.0</version>
    <name>cloud-disk</name>
    <description>Distributed lightweight cloud drive</description>

    <properties>
        <java.version>17</java.version>
        <minio.version>8.5.9</minio.version>
    </properties>

    <dependencies>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-web</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-data-redis</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-data-jpa</artifactId>
        </dependency>
        <dependency>
            <groupId>com.h2database</groupId>
            <artifactId>h2</artifactId>
            <scope>runtime</scope>
        </dependency>
        <dependency>
            <groupId>io.minio</groupId>
            <artifactId>minio</artifactId>
            <version>${minio.version}</version>
        </dependency>
        <dependency>
            <groupId>org.projectlombok</groupId>
            <artifactId>lombok</artifactId>
            <optional>true</optional>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-test</artifactId>
            <scope>test</scope>
        </dependency>
    </dependencies>

    <build>
        <plugins>
            <plugin>
                <groupId>org.springframework.boot</groupId>
                <artifactId>spring-boot-maven-plugin</artifactId>
                <configuration>
                    <excludes>
                        <exclude>
                            <groupId>org.projectlombok</groupId>
                            <artifactId>lombok</artifactId>
                        </exclude>
                    </excludes>
                </configuration>
            </plugin>
        </plugins>
    </build>
</project>
```

- [ ] **Step 2: Create application.yml**

```yaml
server:
  port: 8080

spring:
  threads:
    virtual:
      enabled: true
  datasource:
    url: jdbc:h2:file:./data/clouddisk;AUTO_SERVER=TRUE
    driver-class-name: org.h2.Driver
    username: sa
    password:
  jpa:
    hibernate:
      ddl-auto: update
    show-sql: false
    properties:
      hibernate:
        format_sql: true
  data:
    redis:
      host: localhost
      port: 6379

minio:
  endpoint: http://localhost:9000
  access-key: minioadmin
  secret-key: minioadmin
  bucket: cloud-disk

logging:
  level:
    root: INFO
    com.clouddisk: DEBUG
```

- [ ] **Step 3: Create main application class**

```java
package com.clouddisk;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class CloudDiskApplication {
    public static void main(String[] args) {
        SpringApplication.run(CloudDiskApplication.class, args);
    }
}
```

- [ ] **Step 4: Create entity classes**

```java
package com.clouddisk.entity;

import jakarta.persistence.*;
import lombok.*;
import java.time.LocalDateTime;

@Entity
@Table(name = "file_records")
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class FileRecord {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long fileId;

    @Column(nullable = false, unique = true, length = 32)
    private String fileMd5;

    @Column(nullable = false)
    private String fileName;

    @Column(nullable = false)
    private Long fileSize;

    @Column(nullable = false)
    private String storagePath;

    @Column(nullable = false)
    private LocalDateTime uploadTime;
}
```

```java
package com.clouddisk.entity;

import jakarta.persistence.*;
import lombok.*;
import java.time.LocalDateTime;

@Entity
@Table(name = "chunk_records")
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class ChunkRecord {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long chunkId;

    @Column(nullable = false, length = 32)
    private String fileMd5;

    @Column(nullable = false)
    private Integer chunkIndex;

    @Column(nullable = false)
    private Long chunkSize;

    @Column(nullable = false)
    private LocalDateTime uploadedAt;
}
```

```java
package com.clouddisk.entity;

import jakarta.persistence.*;
import lombok.*;
import java.time.LocalDateTime;

@Entity
@Table(name = "share_records")
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class ShareRecord {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long shareId;

    @Column(nullable = false)
    private Long fileId;

    @Column(nullable = false)
    private String shareToken;

    @Column(nullable = false)
    private LocalDateTime expireAt;

    @Column(nullable = false)
    private LocalDateTime createdAt;
}
```

- [ ] **Step 5: Create repository interfaces**

```java
package com.clouddisk.repository;

import com.clouddisk.entity.FileRecord;
import org.springframework.data.jpa.repository.JpaRepository;
import java.util.Optional;

public interface FileRecordRepository extends JpaRepository<FileRecord, Long> {
    Optional<FileRecord> findByFileMd5(String fileMd5);
    boolean existsByFileMd5(String fileMd5);
}
```

```java
package com.clouddisk.repository;

import com.clouddisk.entity.ChunkRecord;
import org.springframework.data.jpa.repository.JpaRepository;
import java.util.List;

public interface ChunkRecordRepository extends JpaRepository<ChunkRecord, Long> {
    List<ChunkRecord> findByFileMd5OrderByChunkIndexAsc(String fileMd5);
    boolean existsByFileMd5AndChunkIndex(String fileMd5, Integer chunkIndex);
    long countByFileMd5(String fileMd5);
}
```

```java
package com.clouddisk.repository;

import com.clouddisk.entity.ShareRecord;
import org.springframework.data.jpa.repository.JpaRepository;
import java.util.Optional;

public interface ShareRecordRepository extends JpaRepository<ShareRecord, Long> {
    Optional<ShareRecord> findByShareToken(String shareToken);
}
```

- [ ] **Step 6: Create MinIO configuration**

```java
package com.clouddisk.config;

import io.minio.MinioClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class MinioConfig {
    @Value("${minio.endpoint}")
    private String endpoint;

    @Value("${minio.access-key}")
    private String accessKey;

    @Value("${minio.secret-key}")
    private String secretKey;

    @Bean
    public MinioClient minioClient() {
        return MinioClient.builder()
                .endpoint(endpoint)
                .credentials(accessKey, secretKey)
                .build();
    }
}
```

- [ ] **Step 7: Verify build compiles**

```bash
mvn clean compile
```

Expected: BUILD SUCCESS

---

## Task 3: Core API Implementation (Chunked Upload, Merge, Share)

**Covers:** T3 (Core Java high-concurrency APIs)

**Files:**
- Create: `src/main/java/com/clouddisk/dto/CheckResult.java`
- Create: `src/main/java/com/clouddisk/dto/UploadResult.java`
- Create: `src/main/java/com/clouddisk/dto/MergeRequest.java`
- Create: `src/main/java/com/clouddisk/dto/ShareRequest.java`
- Create: `src/main/java/com/clouddisk/dto/ShareResult.java`
- Create: `src/main/java/com/clouddisk/service/FileService.java`
- Create: `src/main/java/com/clouddisk/controller/FileController.java`
- Create: `src/main/java/com/clouddisk/exception/GlobalExceptionHandler.java`

**Interfaces:**
- Consumes: `FileRecordRepository`, `ChunkRecordRepository`, `ShareRecordRepository`, `MinioClient`, `StringRedisTemplate`
- Produces: 4 REST endpoints — `POST /file/check`, `POST /file/upload/chunk`, `POST /file/merge`, `POST /file/share` + `GET /file/share/{token}`

- [ ] **Step 1: Create DTOs**

```java
package com.clouddisk.dto;

import lombok.*;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class CheckResult {
    private boolean exists;
    private Long fileId;
    private String fileName;
    private Long fileSize;
}
```

```java
package com.clouddisk.dto;

import lombok.*;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class UploadResult {
    private String fileMd5;
    private Integer chunkIndex;
    private boolean alreadyUploaded;
}
```

```java
package com.clouddisk.dto;

import lombok.*;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class MergeRequest {
    private String fileMd5;
    private String fileName;
    private Long fileSize;
    private Integer totalChunks;
}
```

```java
package com.clouddisk.dto;

import lombok.*;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class ShareRequest {
    private Long fileId;
    private Integer expireMinutes;
}
```

```java
package com.clouddisk.dto;

import lombok.*;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class ShareResult {
    private String shareToken;
    private String shareUrl;
    private java.time.LocalDateTime expireAt;
}
```

- [ ] **Step 2: Create FileService with all business logic**

```java
package com.clouddisk.service;

import com.clouddisk.dto.*;
import com.clouddisk.entity.*;
import com.clouddisk.repository.*;
import io.minio.*;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.web.multipart.MultipartFile;

import java.io.InputStream;
import java.security.MessageDigest;
import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.TimeUnit;

@Service
@RequiredArgsConstructor
@Slf4j
public class FileService {

    private final FileRecordRepository fileRecordRepository;
    private final ChunkRecordRepository chunkRecordRepository;
    private final ShareRecordRepository shareRecordRepository;
    private final MinioClient minioClient;
    private final StringRedisTemplate stringRedisTemplate;

    private static final String CHUNK_BIT_MAP_PREFIX = "chunk:bitmap:";
    private static final String MERGE_LOCK_PREFIX = "merge:lock:";
    private static final String BUCKET = "cloud-disk";
    private static final String CHUNK_DIR = "chunks/";
    private static final long CHUNK_SIZE = 5 * 1024 * 1024; // 5MB

    /**
     * Check if file already exists (instant upload / 秒传)
     */
    public CheckResult checkFile(String fileMd5) {
        Optional<FileRecord> existing = fileRecordRepository.findByFileMd5(fileMd5);
        if (existing.isPresent()) {
            FileRecord record = existing.get();
            return CheckResult.builder()
                    .exists(true)
                    .fileId(record.getFileId())
                    .fileName(record.getFileName())
                    .fileSize(record.getFileSize())
                    .build();
        }
        return CheckResult.builder().exists(false).build();
    }

    /**
     * Upload a single chunk (分片上传与断点续传)
     */
    public UploadResult uploadChunk(MultipartFile chunk, String fileMd5, Integer chunkIndex) throws Exception {
        String chunkKey = CHUNK_BIT_MAP_PREFIX + fileMd5;

        // Check if chunk already uploaded via Redis bitmap
        Boolean alreadySet = stringRedisTemplate.opsForValue().getBit(chunkKey, chunkIndex);
        if (Boolean.TRUE.equals(alreadySet)) {
            return UploadResult.builder()
                    .fileMd5(fileMd5)
                    .chunkIndex(chunkIndex)
                    .alreadyUploaded(true)
                    .build();
        }

        // Upload chunk to MinIO
        String objectName = CHUNK_DIR + fileMd5 + "/" + chunkIndex;
        minioClient.putObject(PutObjectArgs.builder()
                .bucket(BUCKET)
                .object(objectName)
                .stream(chunk.getInputStream(), chunk.getSize(), -1)
                .contentType("application/octet-stream")
                .build());

        // Mark chunk as received in Redis bitmap
        stringRedisTemplate.opsForValue().setBit(chunkKey, chunkIndex, true);

        // Persist chunk record to H2
        ChunkRecord chunkRecord = ChunkRecord.builder()
                .fileMd5(fileMd5)
                .chunkIndex(chunkIndex)
                .chunkSize(chunk.getSize())
                .uploadedAt(LocalDateTime.now())
                .build();
        chunkRecordRepository.save(chunkRecord);

        return UploadResult.builder()
                .fileMd5(fileMd5)
                .chunkIndex(chunkIndex)
                .alreadyUploaded(false)
                .build();
    }

    /**
     * Get chunk upload status (for resume)
     */
    public Map<Integer, Boolean> getChunkStatus(String fileMd5, int totalChunks) {
        String chunkKey = CHUNK_BIT_MAP_PREFIX + fileMd5;
        Map<Integer, Boolean> status = new LinkedHashMap<>();
        for (int i = 0; i < totalChunks; i++) {
            Boolean bit = stringRedisTemplate.opsForValue().getBit(chunkKey, i);
            status.put(i, Boolean.TRUE.equals(bit));
        }
        return status;
    }

    /**
     * Merge all chunks into final file (分片合并)
     * Uses distributed lock to prevent duplicate merge triggers.
     * Uses MinIO composeObject for server-side merge (no in-memory concat).
     */
    public FileRecord mergeChunks(MergeRequest request) throws Exception {
        String lockKey = MERGE_LOCK_PREFIX + request.getFileMd5();

        // Distributed lock via Redis SETNX with spin retry
        boolean acquired = false;
        int retries = 0;
        while (!acquired && retries < 30) {
            acquired = Boolean.TRUE.equals(
                    stringRedisTemplate.opsForValue().setIfAbsent(lockKey, "1", 60, TimeUnit.SECONDS));
            if (!acquired) {
                Thread.sleep(200);
                retries++;
            }
        }
        if (!acquired) {
            throw new RuntimeException("Merge already in progress for file: " + request.getFileMd5());
        }

        try {
            // Check if already merged
            Optional<FileRecord> existing = fileRecordRepository.findByFileMd5(request.getFileMd5());
            if (existing.isPresent()) {
                return existing.get();
            }

            // Build compose source list from chunks
            List<ComposeSource> sources = new ArrayList<>();
            for (int i = 0; i < request.getTotalChunks(); i++) {
                sources.add(ComposeSource.builder()
                        .bucket(BUCKET)
                        .object(CHUNK_DIR + request.getFileMd5() + "/" + i)
                        .build());
            }

            // Server-side compose — no data downloaded to Java heap
            String finalPath = "files/" + request.getFileMd5() + "/" + request.getFileName();
            minioClient.composeObject(ComposeObjectArgs.builder()
                    .bucket(BUCKET)
                    .object(finalPath)
                    .sources(sources)
                    .build());

            // Verify MD5 of merged object
            InputStream mergedStream = minioClient.getObject(GetObjectArgs.builder()
                    .bucket(BUCKET)
                    .object(finalPath)
                    .build());
            String computedMd5 = calculateMd5(mergedStream);
            mergedStream.close();

            if (!computedMd5.equalsIgnoreCase(request.getFileMd5())) {
                // Cleanup on mismatch
                minioClient.removeObject(RemoveObjectArgs.builder()
                        .bucket(BUCKET).object(finalPath).build());
                throw new RuntimeException("MD5 mismatch after merge. Expected: "
                        + request.getFileMd5() + ", Got: " + computedMd5);
            }

            // Persist file record
            FileRecord record = FileRecord.builder()
                    .fileMd5(request.getFileMd5())
                    .fileName(request.getFileName())
                    .fileSize(request.getFileSize())
                    .storagePath(finalPath)
                    .uploadTime(LocalDateTime.now())
                    .build();
            fileRecordRepository.save(record);

            // Cleanup chunks from MinIO
            for (int i = 0; i < request.getTotalChunks(); i++) {
                try {
                    minioClient.removeObject(RemoveObjectArgs.builder()
                            .bucket(BUCKET)
                            .object(CHUNK_DIR + request.getFileMd5() + "/" + i)
                            .build());
                } catch (Exception e) {
                    log.warn("Failed to cleanup chunk {}: {}", i, e.getMessage());
                }
            }

            // Cleanup Redis bitmap
            stringRedisTemplate.delete(CHUNK_BIT_MAP_PREFIX + request.getFileMd5());

            log.info("Merge complete for file: {} ({})", request.getFileName(), request.getFileMd5());
            return record;
        } finally {
            stringRedisTemplate.delete(lockKey);
        }
    }

    /**
     * Create short-lived share link (短效分享链接)
     */
    public ShareResult createShareLink(ShareRequest request) {
        FileRecord fileRecord = fileRecordRepository.findById(request.getFileId())
                .orElseThrow(() -> new RuntimeException("File not found: " + request.getFileId()));

        String token = UUID.randomUUID().toString().replace("-", "").substring(0, 16);
        LocalDateTime expireAt = LocalDateTime.now().plusMinutes(request.getExpireMinutes());

        ShareRecord shareRecord = ShareRecord.builder()
                .fileId(request.getFileId())
                .shareToken(token)
                .expireAt(expireAt)
                .createdAt(LocalDateTime.now())
                .build();
        shareRecordRepository.save(shareRecord);

        // Also store in Redis for fast TTL check
        stringRedisTemplate.opsForValue().set(
                "share:" + token,
                String.valueOf(request.getFileId()),
                request.getExpireMinutes(),
                TimeUnit.MINUTES);

        return ShareResult.builder()
                .shareToken(token)
                .shareUrl("/file/share/" + token)
                .expireAt(expireAt)
                .build();
    }

    /**
     * Validate and resolve share link
     */
    public FileRecord resolveShareLink(String token) {
        // Fast check via Redis
        String fileIdStr = stringRedisTemplate.opsForValue().get("share:" + token);
        if (fileIdStr == null) {
            throw new RuntimeException("Share link expired or invalid");
        }

        Long fileId = Long.parseLong(fileIdStr);
        return fileRecordRepository.findById(fileId)
                .orElseThrow(() -> new RuntimeException("File not found for share"));
    }

    /**
     * Get download presigned URL
     */
    public String getDownloadUrl(String storagePath) throws Exception {
        return minioClient.getPresignedObjectUrl(GetPresignedObjectUrlArgs.builder()
                .method(Method.GET)
                .bucket(BUCKET)
                .object(storagePath)
                .expiry(3600) // 1 hour
                .build());
    }

    private String calculateMd5(InputStream inputStream) throws Exception {
        MessageDigest md5 = MessageDigest.getInstance("MD5");
        byte[] buffer = new byte[8192];
        int bytesRead;
        while ((bytesRead = inputStream.read(buffer)) != -1) {
            md5.update(buffer, 0, bytesRead);
        }
        byte[] digest = md5.digest();
        StringBuilder sb = new StringBuilder();
        for (byte b : digest) {
            sb.append(String.format("%02x", b));
        }
        return sb.toString();
    }
}
```

- [ ] **Step 3: Create FileController**

```java
package com.clouddisk.controller;

import com.clouddisk.dto.*;
import com.clouddisk.entity.FileRecord;
import com.clouddisk.service.FileService;
import lombok.RequiredArgsConstructor;
import org.springframework.core.io.InputStreamResource;
import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.multipart.MultipartFile;

import java.io.InputStream;
import java.util.Map;

@RestController
@RequestMapping("/file")
@RequiredArgsConstructor
public class FileController {

    private final FileService fileService;

    @PostMapping("/check")
    public ResponseEntity<CheckResult> checkFile(@RequestParam("fileMd5") String fileMd5) {
        return ResponseEntity.ok(fileService.checkFile(fileMd5));
    }

    @PostMapping("/upload/chunk")
    public ResponseEntity<UploadResult> uploadChunk(
            @RequestParam("chunk") MultipartFile chunk,
            @RequestParam("fileMd5") String fileMd5,
            @RequestParam("chunkIndex") Integer chunkIndex) throws Exception {
        return ResponseEntity.ok(fileService.uploadChunk(chunk, fileMd5, chunkIndex));
    }

    @GetMapping("/upload/status")
    public ResponseEntity<Map<Integer, Boolean>> getChunkStatus(
            @RequestParam("fileMd5") String fileMd5,
            @RequestParam("totalChunks") Integer totalChunks) {
        return ResponseEntity.ok(fileService.getChunkStatus(fileMd5, totalChunks));
    }

    @PostMapping("/merge")
    public ResponseEntity<FileRecord> mergeChunks(@RequestBody MergeRequest request) throws Exception {
        return ResponseEntity.ok(fileService.mergeChunks(request));
    }

    @PostMapping("/share")
    public ResponseEntity<ShareResult> createShare(@RequestBody ShareRequest request) {
        return ResponseEntity.ok(fileService.createShareLink(request));
    }

    @GetMapping("/share/{token}")
    public ResponseEntity<FileRecord> resolveShare(@PathVariable String token) {
        return ResponseEntity.ok(fileService.resolveShareLink(token));
    }

    @GetMapping("/download/{fileId}")
    public ResponseEntity<InputStreamResource> download(@PathVariable Long fileId) throws Exception {
        FileRecord record = fileService.resolveShareLink(String.valueOf(fileId));
        // For direct download, return presigned URL approach
        String url = fileService.getDownloadUrl(record.getStoragePath());
        return ResponseEntity.status(HttpStatus.FOUND)
                .header(HttpHeaders.LOCATION, url)
                .build();
    }
}
```

- [ ] **Step 4: Create GlobalExceptionHandler**

```java
package com.clouddisk.exception;

import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;

@RestControllerAdvice
public class GlobalExceptionHandler {

    @ExceptionHandler(RuntimeException.class)
    public ResponseEntity<Map<String, String>> handleRuntime(RuntimeException ex) {
        return ResponseEntity.badRequest().body(Map.of("error", ex.getMessage()));
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<Map<String, String>> handleGeneral(Exception ex) {
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(Map.of("error", "Internal server error: " + ex.getMessage()));
    }
}
```

- [ ] **Step 5: Verify full build**

```bash
mvn clean package -DskipTests
```

Expected: BUILD SUCCESS, jar in `target/cloud-disk-1.0.0.jar`

- [ ] **Step 6: Start application and verify endpoints**

```bash
java -jar target/cloud-disk-1.0.0.jar
```

Wait for startup, then test:

```bash
# Test instant upload check
curl -X POST "http://localhost:8080/file/check?fileMd5=d41d8cd98f00b204e9800998ecf8427e"

# Test share link creation
curl -X POST http://localhost:8080/file/share \
  -H "Content-Type: application/json" \
  -d '{"fileId":1,"expireMinutes":30}'
```

Expected: JSON responses with proper structure.

---

## Task 4: Self-Healing Build Verification

**Covers:** T4 (Exception capture and environment self-healing)

This task is not a code-writing task — it's a verification checkpoint.

- [ ] **Step 1: Clean build from scratch**

```bash
mvn clean package -DskipTests
```

If BUILD FAILS: read the error output, fix the issue (dependency conflict, missing class, config error), re-run until BUILD SUCCESS.

Common fixes:
- Port conflict → change `server.port` in application.yml
- MinIO SDK version conflict → adjust `minio.version` in pom.xml
- H2 lock file → delete `data/clouddisk.mv.db` and `data/clouddisk.trace.db`
- Redis connection refused → verify `docker compose ps` shows redis healthy

- [ ] **Step 2: Verify application starts without errors**

```bash
java -jar target/cloud-disk-1.0.0.jar
```

Check console for `Started CloudDiskApplication in X seconds`. If Spring fails to start:
- Check port 8080 is free
- Check Redis is reachable (`docker exec cloud-disk-redis redis-cli ping`)
- Check MinIO is reachable (`curl http://localhost:9000/minio/health/live`)

- [ ] **Step 3: Verify all 4 endpoints respond**

```bash
curl -X POST "http://localhost:8080/file/check?fileMd5=abc123"
curl -X POST http://localhost:8080/file/merge -H "Content-Type: application/json" -d '{"fileMd5":"abc123","fileName":"test.txt","fileSize":1024,"totalChunks":1}'
curl -X POST http://localhost:8080/file/share -H "Content-Type: application/json" -d '{"fileId":1,"expireMinutes":5}'
curl http://localhost:8080/file/share/nonexistent
```

All should return JSON (even if error responses), confirming the app is live.

---

## Task 5: Python Stress Test + Performance Report

**Covers:** T5 (End-to-end performance pressure test)

**Files:**
- Create: `stress_test.py`

**Interfaces:**
- Consumes: The running Spring Boot application on port 8080
- Produces: Console output with timing, success rate, and performance report

- [ ] **Step 1: Create stress_test.py**

```python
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
    """Upload a single chunk. Returns (index, success, elapsed_ms)."""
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
        return index, resp.status_code == 200, elapsed
    except Exception as e:
        elapsed = (time.time() - start) * 1000
        return index, False, elapsed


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
    print("\n[2/4] Checking instant upload (秒传)...")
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
            idx, success, elapsed_ms = future.result()
            results.append((idx, success, elapsed_ms))
            if success:
                success_count += 1
                status = "OK"
            else:
                fail_count += 1
                status = "FAIL"
            print(f"  Chunk {idx:>3d}: {status} ({elapsed_ms:.0f}ms)")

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
```

- [ ] **Step 2: Install Python dependencies**

```bash
pip install requests
```

- [ ] **Step 3: Run stress test (with app running)**

```bash
python stress_test.py
```

Expected output: Timing for each chunk, merge result, and a final performance report table.

- [ ] **Step 4: Document results**

Record the actual numbers from the stress test output into this plan or a separate report file.

---

## Task Dependencies

```
T1 (Docker) ──→ T2 (Scaffold) ──→ T3 (APIs) ──→ T4 (Self-heal) ──→ T5 (Stress test)
```

All tasks are sequential. Each builds on the previous.

## Verification Summary

After all tasks complete:
1. `docker compose ps` — all containers healthy
2. `curl http://localhost:8080/file/check?fileMd5=test` — returns JSON
3. `python stress_test.py` — produces performance report
4. Instant upload check returns `exists: true` after first upload
