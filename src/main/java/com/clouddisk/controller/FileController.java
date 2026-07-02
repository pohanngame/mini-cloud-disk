package com.clouddisk.controller;

import com.clouddisk.dto.*;
import com.clouddisk.entity.FileRecord;
import com.clouddisk.service.FileService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.multipart.MultipartFile;

import java.util.Map;

@RestController
@RequestMapping("/file")
@RequiredArgsConstructor
public class FileController {

    private final FileService fileService;

    @PostMapping("/check")
    public ResponseEntity<CheckResult> checkFile(@RequestParam String fileMd5) {
        return ResponseEntity.ok(fileService.checkFile(fileMd5));
    }

    @PostMapping("/upload/chunk")
    public ResponseEntity<UploadResult> uploadChunk(
            @RequestParam("chunk") MultipartFile chunk,
            @RequestParam String fileMd5,
            @RequestParam int chunkIndex) throws Exception {
        return ResponseEntity.ok(fileService.uploadChunk(chunk, fileMd5, chunkIndex));
    }

    @GetMapping("/upload/status")
    public ResponseEntity<Map<Integer, Boolean>> getChunkStatus(
            @RequestParam String fileMd5,
            @RequestParam int totalChunks) {
        return ResponseEntity.ok(fileService.getChunkStatus(fileMd5, totalChunks));
    }

    @PostMapping("/merge")
    public ResponseEntity<FileRecord> mergeChunks(@RequestBody MergeRequest request) throws Exception {
        return ResponseEntity.ok(fileService.mergeChunks(request));
    }

    @PostMapping("/share")
    public ResponseEntity<ShareResult> createShareLink(@RequestBody ShareRequest request) {
        return ResponseEntity.ok(fileService.createShareLink(request));
    }

    @GetMapping("/share/{token}")
    public ResponseEntity<FileRecord> resolveShareLink(@PathVariable String token) {
        return ResponseEntity.ok(fileService.resolveShareLink(token));
    }

    @GetMapping("/download/{fileId}")
    public ResponseEntity<Void> downloadFile(@PathVariable String fileId) throws Exception {
        FileRecord fileRecord = fileService.getFileInfo(fileId);
        String url = fileService.getDownloadUrl(fileRecord.getStoragePath());
        return ResponseEntity.status(302).header("Location", url).build();
    }
}
