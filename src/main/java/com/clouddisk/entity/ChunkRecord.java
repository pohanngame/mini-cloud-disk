package com.clouddisk.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

@Entity
@Table(name = "chunk_records")
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class ChunkRecord {

    @Id
    @Column(length = 64)
    private String chunkId;

    @Column(nullable = false, length = 64)
    private String fileMd5;

    @Column(nullable = false)
    private Integer chunkIndex;

    @Column(nullable = false)
    private Long chunkSize;

    @Column(nullable = false)
    private LocalDateTime uploadedAt;
}
