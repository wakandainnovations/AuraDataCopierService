package com.lit.fire.flame;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Properties;

/**
 * One-off: fills the *_history tables (see PostRetention.HISTORY_TABLES) with the posts PostRetention purged
 * before it kept history, reading them from a backup restored into schema {@code args[0]} (default
 * pre_retention) of the same database: its mentions, mention_entities and raw post tables. Every purged post
 * (purged_posts) found in the backup is copied, without its text and links, by the same SQL PostRetention uses.
 * Posts already in history are left alone, so running it again changes nothing.
 *
 *   mvn -q compile exec:java -Dexec.mainClass=com.lit.fire.flame.HistoryBackfill -Dexec.args=pre_retention
 */
public final class HistoryBackfill {

    public static void main(String[] args) throws SQLException {
        String schema = args.length > 0 ? args[0] : "pre_retention";
        if (!schema.matches("[a-z_][a-z0-9_]*")) throw new IllegalArgumentException("bad schema name: " + schema);
        Properties props = App.loadProperties();
        try (Connection c = DriverManager.getConnection(props.getProperty("db.url"), props.getProperty("db.user"),
                props.getProperty("db.password"))) {
            c.setAutoCommit(false);
            if (!PostRetention.exists(c, schema + ".mentions")) throw new IllegalStateException(schema + ".mentions is missing");
            PostRetention.ensureTables(c);
            try (Statement st = c.createStatement()) {
                st.execute("CREATE TEMP TABLE purge_raw ON COMMIT DROP AS SELECT platform, post_id FROM purged_posts");
                st.execute("CREATE INDEX ON purge_raw (platform, post_id)");
                st.execute("CREATE TEMP TABLE purge_mentions ON COMMIT DROP AS " +
                    "SELECT m.id FROM " + schema + ".mentions m JOIN purge_raw pr ON pr.platform = m.platform AND pr.post_id = m.post_id");
                st.execute("ANALYZE purge_raw");
                st.execute("ANALYZE purge_mentions");
                int mentions = PostRetention.archiveHistory(st, schema + ".");
                c.commit();
                StringBuilder counts = new StringBuilder();
                for (String[] h : PostRetention.HISTORY_TABLES) {
                    try (ResultSet rs = st.executeQuery("SELECT count(*) FROM " + h[0] + "_history")) {
                        rs.next();
                        counts.append(' ').append(h[0]).append("_history=").append(rs.getLong(1));
                    }
                }
                System.out.println("Backfilled " + mentions + " mentions from " + schema + ". History now:" + counts);
            } catch (SQLException e) {
                c.rollback();
                throw e;
            }
        }
    }
}
