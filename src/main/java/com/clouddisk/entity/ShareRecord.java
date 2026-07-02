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
@Table(name = "share_records")
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class ShareRecord {

    @Id
    @Column(length = 64)
    private String shareId;

    @Column(nullable = false, length = 64)
    private String fileId;

    @Column(unique = true, nullable = false, length = 128)
    private String shareToken;

    @Column(nullable = false)
    private LocalDateTime expireAt;

    @Column(nullable = false)
    private LocalDateTime createdAt;
}
