package com.clouddisk.repository;

import com.clouddisk.entity.FileRecord;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;

public interface FileRecordRepository extends JpaRepository<FileRecord, String> {

    Optional<FileRecord> findByFileMd5(String fileMd5);

    boolean existsByFileMd5(String fileMd5);
}
