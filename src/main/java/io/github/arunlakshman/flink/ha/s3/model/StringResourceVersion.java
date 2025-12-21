package io.github.arunlakshman.flink.ha.s3.model;

import org.apache.flink.runtime.persistence.ResourceVersion;
import org.apache.flink.util.Preconditions;

import lombok.Getter;
import lombok.ToString;

import java.util.Objects;

/**
 * String-based resource version implementation for S3 ETags.
 *
 * <p>Used by {@code S3StateHandleStore} to represent the version (ETag) of an S3 object.
 */
@Getter
@ToString
public class StringResourceVersion implements ResourceVersion<StringResourceVersion> {

    private static final long serialVersionUID = 1L;

    public static final StringResourceVersion NOT_EXISTING = new StringResourceVersion(null);

    private final String etag;

    private StringResourceVersion(String etag) {
        this.etag = etag;
    }

    public static StringResourceVersion valueOf(String etag) {
        return new StringResourceVersion(Preconditions.checkNotNull(etag));
    }

    @Override
    public boolean isExisting() {
        return etag != null;
    }

    @Override
    public int compareTo(StringResourceVersion o) {
        if (etag == null) {
            return o.etag == null ? 0 : -1;
        }
        if (o.etag == null) {
            return 1;
        }
        return etag.compareTo(o.etag);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        StringResourceVersion that = (StringResourceVersion) o;
        return Objects.equals(etag, that.etag);
    }

    @Override
    public int hashCode() {
        return Objects.hash(etag);
    }
}

