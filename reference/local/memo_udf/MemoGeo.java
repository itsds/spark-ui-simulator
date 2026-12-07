package ref;

import java.lang.management.ManagementFactory;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.spark.sql.api.java.UDF1;

/**
 * An IP-to-city UDF that memoizes the record it looked up for every distinct IP address in a static map: one map per
 * executor JVM, shared by its task threads, never cleared (gc_pressure.py, part C). The record stands in for what a
 * GeoIP reader decodes from its database for one address: city, region and country as new strings, the location as
 * two doubles. The UDF returns the city.
 */
public class MemoGeo implements UDF1<String, String> {
    static final ConcurrentHashMap<String, Geo> CACHE = new ConcurrentHashMap<>();

    static final class Geo {
        final String city;
        final String region;
        final String country;
        final double lat;
        final double lon;

        Geo(String city, String region, String country, double lat, double lon) {
            this.city = city;
            this.region = region;
            this.country = country;
            this.lat = lat;
            this.lon = lon;
        }
    }

    @Override
    public String call(String ip) {
        if (ip == null) {
            return null;
        }
        return CACHE.computeIfAbsent(ip, MemoGeo::lookup).city;
    }

    /** A decoded record: each lookup builds its own strings (a database reader decodes them from bytes). */
    static Geo lookup(String ip) {
        int h = ip.hashCode();
        String city = new StringBuilder(10).append("City-").append(10000 + (h & 0x3fff)).toString();
        String region = new StringBuilder(10).append("Region-").append(100 + ((h >>> 14) & 0x1ff)).toString();
        String country = new StringBuilder(2).append((char) ('A' + ((h >>> 23) & 15))).append('E').toString();
        return new Geo(city, region, country, (h & 0xffff) / 1000.0, ((h >>> 16) & 0xffff) / 1000.0);
    }

    /** `gc_now(x)`: a System.gc() (a full collection the G1 log shows with the live heap after it), then this JVM's
     * pid and map size. */
    public static class GcNow implements UDF1<Long, String> {
        @Override
        public String call(Long x) {
            System.gc();
            return ManagementFactory.getRuntimeMXBean().getName().split("@")[0] + ":" + CACHE.size();
        }
    }
}
