package com.lit.fire.flame;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Properties;

/**
 * One-off: fills mention_breakdown_archive, mention_views_archive and mention_author_archive for the posts
 * PostRetention purged before it archived breakdowns (purged_posts.purged_at before archive_meta
 * 'breakdowns_since'), reading them from a backup restored into schema {@code args[0]} (default
 * pre_retention) of the same database: its mentions, mention_entities and raw post tables. Uses the same
 * SQL as PostRetention. Runs once: it records 'breakdowns_backfilled' in archive_meta and refuses to run again.
 *
 *   mvn -q compile exec:java -Dexec.mainClass=com.lit.fire.flame.BreakdownBackfill -Dexec.args=pre_retention
 */
public final class BreakdownBackfill {

    public static void main(String[] args) throws SQLException {
        String schema = args.length > 0 ? args[0] : "pre_retention";
        if (!schema.matches("[a-z_][a-z0-9_]*")) throw new IllegalArgumentException("bad schema name: " + schema);
        Properties props = App.loadProperties();
        try (Connection c = DriverManager.getConnection(props.getProperty("db.url"), props.getProperty("db.user"),
                props.getProperty("db.password"))) {
            c.setAutoCommit(false);
            if (!PostRetention.exists(c, schema + ".mentions")) throw new IllegalStateException(schema + ".mentions is missing");
            try (Statement st = c.createStatement()) {
                // 'breakdowns_since' is written by the copier's first run on the breakdown-archiving code. Until
                // then the copier still purges without archiving breakdowns, and those posts must be backfilled too.
                boolean since = PostRetention.exists(c, "archive_meta");
                if (since) {
                    try (ResultSet rs = st.executeQuery("SELECT 1 FROM archive_meta WHERE key = 'breakdowns_since'")) {
                        since = rs.next();
                    }
                }
                if (!since) {
                    System.out.println("archive_meta 'breakdowns_since' is not set: restart AuraDataCopierService on the new code first.");
                    return;
                }
                try (ResultSet rs = st.executeQuery("SELECT value FROM archive_meta WHERE key = 'breakdowns_backfilled'")) {
                    if (rs.next()) {
                        System.out.println("Already backfilled at " + rs.getString(1) + "; nothing to do.");
                        return;
                    }
                }
                st.execute("CREATE TEMP TABLE purge_raw ON COMMIT DROP AS SELECT platform, post_id FROM purged_posts " +
                    "WHERE purged_at < (SELECT value::timestamptz FROM archive_meta WHERE key = 'breakdowns_since')");
                st.execute("CREATE INDEX ON purge_raw (platform, post_id)");
                st.execute("CREATE TEMP TABLE purge_mentions ON COMMIT DROP AS " +
                    "SELECT m.id, m.platform, m.post_id, m.post_date, m.sentiment, m.sentiment_score, m.review_aspect_category " +
                    "FROM " + schema + ".mentions m JOIN purge_raw pr ON pr.platform = m.platform AND pr.post_id = m.post_id");
                st.execute("ANALYZE purge_raw");
                st.execute("ANALYZE purge_mentions");
                long posts, mentions;
                try (ResultSet rs = st.executeQuery("SELECT (SELECT count(*) FROM purge_raw), (SELECT count(*) FROM purge_mentions)")) {
                    rs.next();
                    posts = rs.getLong(1);
                    mentions = rs.getLong(2);
                }
                int rows = PostRetention.archiveBreakdowns(st, schema + ".");
                PostRetention.archiveViews(st, schema + ".");
                PostRetention.archiveAuthors(st, schema + ".");
                st.executeUpdate("INSERT INTO archive_meta (key, value) VALUES ('breakdowns_backfilled', now()::text)");
                c.commit();
                System.out.println("Backfilled breakdowns for " + posts + " purged posts (" + mentions +
                    " of them mentions in " + schema + "): " + rows + " breakdown rows.");
            } catch (SQLException e) {
                c.rollback();
                throw e;
            }
        }
    }
}
