package io.github.arunlakshman.flink.ha.s3;

import io.github.arunlakshman.flink.ha.s3.model.LeaderInformation;

import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class S3UtilsTest {

    @Test
    void encodeAndParseLeaderInformationRoundTrip() {
        LeaderInformation leaderInfo =
                new LeaderInformation(
                        "jm-1:6123",
                        "550e8400-e29b-41d4-a716-446655440000",
                        1704067200000L,
                        15000L,
                        "resource_manager",
                        "cluster-a",
                        "cGF5bG9hZA==");

        String json = S3Utils.encodeLeaderInformation(leaderInfo);
        LeaderInformation decoded = S3Utils.parseLeaderInformation(json);

        assertEquals(leaderInfo.getLeaderAddress(), decoded.getLeaderAddress());
        assertEquals(leaderInfo.getLeaderSessionId(), decoded.getLeaderSessionId());
        assertEquals(leaderInfo.getLeaseTimestamp(), decoded.getLeaseTimestamp());
        assertEquals(leaderInfo.getLeaseDuration(), decoded.getLeaseDuration());
        assertEquals(leaderInfo.getComponent(), decoded.getComponent());
        assertEquals(leaderInfo.getClusterId(), decoded.getClusterId());
        assertEquals(leaderInfo.getData(), decoded.getData());
    }

    @Test
    void parseLeaderInformationThrowsForInvalidJson() {
        assertThrows(IllegalArgumentException.class, () -> S3Utils.parseLeaderInformation("{invalid-json"));
        assertThrows(IllegalArgumentException.class, () -> S3Utils.parseLeaderInformation("   "));
        assertThrows(IllegalArgumentException.class, () -> S3Utils.parseLeaderInformation(null));
    }

    @Test
    void parseLeaderInformationSafelyReturnsEmptyForMalformedInput() {
        Optional<LeaderInformation> result = S3Utils.parseLeaderInformationSafely("{invalid-json");
        assertTrue(result.isEmpty());
    }
}
