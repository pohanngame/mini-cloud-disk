package com.clouddisk.repository;

import com.clouddisk.entity.ShareRecord;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;

public interface ShareRecordRepository extends JpaRepository<ShareRecord, String> {

    Optional<ShareRecord> findByShareToken(String shareToken);
}
