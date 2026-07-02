package com.clouddisk.repository;

import com.clouddisk.entity.ChunkRecord;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

public interface ChunkRecordRepository extends JpaRepository<ChunkRecord, String> {

    List<ChunkRecord> findByFileMd5OrderByChunkIndexAsc(String fileMd5);

    boolean existsByFileMd5AndChunkIndex(String fileMd5, Integer chunkIndex);

    long countByFileMd5(String fileMd5);
}
