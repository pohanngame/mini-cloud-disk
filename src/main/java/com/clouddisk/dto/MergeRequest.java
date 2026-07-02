package com.clouddisk.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class MergeRequest {
    private String fileMd5;
    private String fileName;
    private Long fileSize;
    private Integer totalChunks;
}
