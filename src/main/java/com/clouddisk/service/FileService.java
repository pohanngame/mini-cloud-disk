package com.clouddisk.service;

import com.clouddisk.dto.*;
import com.clouddisk.entity.ChunkRecord;
import com.clouddisk.entity.FileRecord;
import com.clouddisk.entity.ShareRecord;
import com.clouddisk.exception.ConflictException;
import com.clouddisk.exception.NotFoundException;
import com.clouddisk.exception.VerificationException;
import com.clouddisk.repository.ChunkRecordRepository;
import com.clouddisk.repository.FileRecordRepository;
import com.clouddisk.repository.ShareRecordRepository;
import io.minio.*;
import io.minio.http.Method;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.web.multipart.MultipartFile;

import java.io.InputStream;
import java.security.MessageDigest;
import java.time.LocalDateTime;
import java.time.temporal.ChronoUnit;
import java.util.*;
import java.util.concurrent.TimeUnit;

@Slf4j
@Service
@RequiredArgsConstructor
public class FileService {

    private static final String BUCKET = "cloud-disk";
    private static final String CHUNK_PREFIX = "chunks/";
    private static final String FILE_PREFIX = "files/";
    private static final String BITMAP_KEY = "chunk:bitmap:";
    private static final String MERGE_LOCK_KEY = "merge:lock:";
    private static final String SHARE_KEY = "share:";
    private static final int MERGE_MAX_RETRIES = 30;
    private static final long MERGE_RETRY_SLEEP_MS = 200;

    private final StringRedisTemplate redisTemplate;
    private final MinioClient minioClient;
    private final FileRecordRepository fileRecordRepository;
    private final ChunkRecordRepository chunkRecordRepository;
    private final ShareRecordRepository shareRecordRepository;

    public CheckResult checkFile(String fileMd5) {
        return fileRecordRepository.findByFileMd5(fileMd5)
                .map(fr -> CheckResult.builder()
                        .exists(true)
                        .fileId(fr.getFileId())
                        .fileName(fr.getFileName())
                        .fileSize(fr.getFileSize())
                        .build())
                .orElse(CheckResult.builder().exists(false).build());
    }

    public UploadResult uploadChunk(MultipartFile chunk, String fileMd5, int chunkIndex) throws Exception {
        String bitmapKey = BITMAP_KEY + fileMd5;

        // Atomic check-and-set: setBit returns previous value
        Boolean previousBit = redisTemplate.opsForValue().setBit(bitmapKey, chunkIndex, true);
        if (Boolean.TRUE.equals(previousBit)) {
            return UploadResult.builder()
                    .chunkIndex(chunkIndex)
                    .uploaded(true)
                    .message("Chunk already uploaded")
                    .build();
        }

        // Set 24h TTL on bitmap key if this is the first chunk
        if (previousBit == null || !Boolean.TRUE.equals(redisTemplate.hasKey(bitmapKey))) {
            redisTemplate.expire(bitmapKey, 24, TimeUnit.HOURS);
        }

        // Upload chunk to MinIO
        String objectName = CHUNK_PREFIX + fileMd5 + "/" + chunkIndex;
        minioClient.putObject(PutObjectArgs.builder()
                .bucket(BUCKET)
                .object(objectName)
                .stream(chunk.getInputStream(), chunk.getSize(), -1)
                .contentType("application/octet-stream")
                .build());

        // Save ChunkRecord to H2
        String chunkId = UUID.randomUUID().toString().replace("-", "");
        ChunkRecord record = ChunkRecord.builder()
                .chunkId(chunkId)
                .fileMd5(fileMd5)
                .chunkIndex(chunkIndex)
                .chunkSize(chunk.getSize())
                .uploadedAt(LocalDateTime.now())
                .build();
        chunkRecordRepository.save(record);

        return UploadResult.builder()
                .chunkIndex(chunkIndex)
                .uploaded(true)
                .message("Chunk uploaded successfully")
                .build();
    }

    public Map<Integer, Boolean> getChunkStatus(String fileMd5, int totalChunks) {
        Map<Integer, Boolean> status = new LinkedHashMap<>();
        String bitmapKey = BITMAP_KEY + fileMd5;
        List<Long> bits = redisTemplate.opsForValue().bitField(bitmapKey,
                org.springframework.data.redis.connection.BitFieldSubCommands.create()
                        .get(org.springframework.data.redis.connection.BitFieldSubCommands.BitFieldType.unsigned(totalChunks))
                        .valueAt(0));

        if (bits != null && !bits.isEmpty()) {
            long bitmap = bits.get(0);
            for (int i = 0; i < totalChunks; i++) {
                status.put(i, ((bitmap >> i) & 1) == 1);
            }
        } else {
            for (int i = 0; i < totalChunks; i++) {
                status.put(i, false);
            }
        }
        return status;
    }

    public FileRecord mergeChunks(MergeRequest request) throws Exception {
        String fileMd5 = request.getFileMd5();
        String lockKey = MERGE_LOCK_KEY + fileMd5;

        // Distributed lock with spin retry — 10min TTL for large file merges
        boolean locked = false;
        for (int i = 0; i < MERGE_MAX_RETRIES; i++) {
            locked = Boolean.TRUE.equals(redisTemplate.opsForValue().setIfAbsent(lockKey, "1", 10, TimeUnit.MINUTES));
            if (locked) break;
            Thread.sleep(MERGE_RETRY_SLEEP_MS);
        }
        if (!locked) {
            throw new ConflictException("Merge already in progress for file: " + fileMd5);
        }

        try {
            // Check if file already merged
            Optional<FileRecord> existing = fileRecordRepository.findByFileMd5(fileMd5);
            if (existing.isPresent()) {
                return existing.get();
            }

            // Compose chunks into final file using MinIO composeObject
            String finalObjectName = FILE_PREFIX + fileMd5 + "/" + request.getFileName();
            List<ComposeSource> sources = new ArrayList<>();
            for (int i = 0; i < request.getTotalChunks(); i++) {
                sources.add(ComposeSource.builder()
                        .bucket(BUCKET)
                        .object(CHUNK_PREFIX + fileMd5 + "/" + i)
                        .build());
            }

            minioClient.composeObject(ComposeObjectArgs.builder()
                    .bucket(BUCKET)
                    .object(finalObjectName)
                    .sources(sources)
                    .build());

            // Verify MD5 after merge
            try (InputStream is = minioClient.getObject(GetObjectArgs.builder()
                    .bucket(BUCKET)
                    .object(finalObjectName)
                    .build())) {
                MessageDigest digest = MessageDigest.getInstance("MD5");
                byte[] buffer = new byte[8192];
                int bytesRead;
                while ((bytesRead = is.read(buffer)) != -1) {
                    digest.update(buffer, 0, bytesRead);
                }
                byte[] md5Bytes = digest.digest();
                StringBuilder sb = new StringBuilder();
                for (byte b : md5Bytes) {
                    sb.append(String.format("%02x", b));
                }
                String computedMd5 = sb.toString();
                if (!computedMd5.equalsIgnoreCase(fileMd5)) {
                    throw new VerificationException("MD5 mismatch after merge — file may be corrupted");
                }
            }

            // Save FileRecord
            String fileId = UUID.randomUUID().toString().replace("-", "");
            FileRecord fileRecord = FileRecord.builder()
                    .fileId(fileId)
                    .fileMd5(fileMd5)
                    .fileName(request.getFileName())
                    .fileSize(request.getFileSize())
                    .storagePath(finalObjectName)
                    .uploadTime(LocalDateTime.now())
                    .build();
            fileRecordRepository.save(fileRecord);

            // Cleanup: delete chunks from MinIO
            for (int i = 0; i < request.getTotalChunks(); i++) {
                minioClient.removeObject(RemoveObjectArgs.builder()
                        .bucket(BUCKET)
                        .object(CHUNK_PREFIX + fileMd5 + "/" + i)
                        .build());
            }

            // Cleanup: delete Redis bitmap
            redisTemplate.delete(BITMAP_KEY + fileMd5);

            return fileRecord;
        } finally {
            redisTemplate.delete(lockKey);
        }
    }

    public ShareResult createShareLink(ShareRequest request) {
        FileRecord fileRecord = fileRecordRepository.findById(request.getFileId())
                .orElseThrow(() -> new NotFoundException("File not found: " + request.getFileId()));

        String shareToken = UUID.randomUUID().toString().replace("-", "").substring(0, 16);
        long expireMinutes = request.getExpireMinutes() != null ? request.getExpireMinutes() : 30;
        LocalDateTime expireAt = LocalDateTime.now().plus(expireMinutes, ChronoUnit.MINUTES);

        // Save to H2
        String shareId = UUID.randomUUID().toString().replace("-", "");
        ShareRecord shareRecord = ShareRecord.builder()
                .shareId(shareId)
                .fileId(request.getFileId())
                .shareToken(shareToken)
                .expireAt(expireAt)
                .createdAt(LocalDateTime.now())
                .build();
        shareRecordRepository.save(shareRecord);

        // Store in Redis with TTL
        redisTemplate.opsForValue().set(SHARE_KEY + shareToken, request.getFileId(),
                expireMinutes, TimeUnit.MINUTES);

        return ShareResult.builder()
                .shareToken(shareToken)
                .fileId(request.getFileId())
                .expireAt(expireAt)
                .build();
    }

    public FileRecord resolveShareLink(String token) {
        // Check Redis first
        String fileId = redisTemplate.opsForValue().get(SHARE_KEY + token);
        if (fileId != null) {
            return fileRecordRepository.findById(fileId)
                    .orElseThrow(() -> new NotFoundException("File not found for share"));
        }

        // Fall back to H2
        ShareRecord shareRecord = shareRecordRepository.findByShareToken(token)
                .orElseThrow(() -> new NotFoundException("Share link not found or expired"));

        if (!shareRecord.getExpireAt().isAfter(LocalDateTime.now())) {
            shareRecordRepository.delete(shareRecord);
            throw new NotFoundException("Share link has expired");
        }

        // Re-cache in Redis
        long remainingMinutes = ChronoUnit.MINUTES.between(LocalDateTime.now(), shareRecord.getExpireAt());
        if (remainingMinutes > 0) {
            redisTemplate.opsForValue().set(SHARE_KEY + token, shareRecord.getFileId(),
                    remainingMinutes, TimeUnit.MINUTES);
        }

        return fileRecordRepository.findById(shareRecord.getFileId())
                .orElseThrow(() -> new NotFoundException("File not found for share"));
    }

    public FileRecord getFileInfo(String fileId) {
        return fileRecordRepository.findById(fileId)
                .orElseThrow(() -> new NotFoundException("File not found: " + fileId));
    }

    public String getDownloadUrl(String storagePath) throws Exception {
        return minioClient.getPresignedObjectUrl(GetPresignedObjectUrlArgs.builder()
                .method(Method.GET)
                .bucket(BUCKET)
                .object(storagePath)
                .expiry(1, TimeUnit.HOURS)
                .build());
    }
}
