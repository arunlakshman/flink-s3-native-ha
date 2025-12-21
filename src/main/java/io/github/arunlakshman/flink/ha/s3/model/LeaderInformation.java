package io.github.arunlakshman.flink.ha.s3.model;

import com.fasterxml.jackson.annotation.JsonProperty;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * JSON model for leader election objects stored in S3.
 * Contains leader address, session ID, lease information, and serialized data.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class LeaderInformation {

    @JsonProperty("leaderAddress")
    private String leaderAddress;

    @JsonProperty("leaderSessionId")
    private String leaderSessionId;

    @JsonProperty("leaseTimestamp")
    private long leaseTimestamp;

    @JsonProperty("leaseDuration")
    private long leaseDuration;

    @JsonProperty("component")
    private String component;

    @JsonProperty("clusterId")
    private String clusterId;

    @JsonProperty("data")
    private String data; // base64-encoded binary blob
}
