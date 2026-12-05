package com.lit.fire.flame;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * Deletes posts older than the retention window (data.retention.days, default 28) from `mentions`
 * (+ `mention_entities`) and from the collector's raw tables, after first folding them into small
 * archive tables that are never deleted, so the Whistle site can still show a film's Whistle score,
 * its daily buzz / sentiment trend and its post counts years later.
 *
 * Archive tables (created here if missing):
 *   mention_daily_archive    one row per (entity, day, platform, sentiment, kind) with a post count.
 *                            kind is how whistle-site's sync-aura.mjs screenedCounts() treats the post:
 *                            'genuine', 'promotional', 'irrelevant' (from view mention_signals) or
 *                            'copies' (a caption already counted for that film).
 *   mention_caption_archive  the caption keys (mention_signals.caption_key, 30+ letters) already counted
 *                            per film, so a caption pasted again after its first copy was purged is
 *                            still counted once.
 *   collected_post_archive   purged raw rows per (platform, entity), the "posts collected" count that
 *                            AuraService's tracked releases report (keys as in its USAGE_TABLES).
 *   purged_posts             ids of every purged post, so a post the collector fetches again is neither
 *                            copied into mentions nor counted a second time, and is deleted again.
 *
 * Posts are archived with the classification view mention_signals (whistle-site
 * scripts/sql/mention-signals.sql) gives them, so the score logic lives in one place. Without that view
 * nothing is purged.
 *
 * Raw rows that the sentiment analyser has not scored yet (sentiment_score IS NULL) are kept until it
 * has, so a post collected late with an old date is still counted before it goes. youtube_videos is
 * not a post table and is left alone.
 */
final class PostRetention {

    static final int DEFAULT_DAYS = 28;

    /** platform (as in mentions.platform), raw table, date column, AuraService collected key. */
    private static final String[][] RAW_TABLES = {
        {"X", "x_posts", "created_at", "x"},
        {"INSTAGRAM", "instagram_posts", "timestamp", "instagram"},
        {"YOUTUBE", "youtube_comments", "published_at", "youtubeComments"},
        {"REDDIT", "reddit_posts", "created_at", "reddit"},
    };

    private PostRetention() {}

    static void ensureTables(Connection c) throws SQLException {
        try (Statement st = c.createStatement()) {
            st.execute("CREATE TABLE IF NOT EXISTS mention_daily_archive (" +
                "entity_id bigint NOT NULL, day date NOT NULL, platform varchar(32) NOT NULL, " +
                "sentiment varchar(16) NOT NULL, kind varchar(16) NOT NULL, posts integer NOT NULL, " +
                "PRIMARY KEY (entity_id, day, platform, sentiment, kind))");
            st.execute("CREATE TABLE IF NOT EXISTS mention_caption_archive (" +
                "entity_id bigint NOT NULL, caption_key text NOT NULL, PRIMARY KEY (entity_id, caption_key))");
            st.execute("CREATE TABLE IF NOT EXISTS collected_post_archive (" +
                "platform varchar(32) NOT NULL, entity text NOT NULL, posts bigint NOT NULL, " +
                "PRIMARY KEY (platform, entity))");
            st.execute("CREATE TABLE IF NOT EXISTS purged_posts (" +
                "platform varchar(16) NOT NULL, post_id varchar(255) NOT NULL, " +
                "purged_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (platform, post_id))");
        }
        c.commit();
    }

    /** Archives and deletes everything older than {@code days}. One transaction: all of it or nothing. */
    static void purge(Connection c, int days) throws SQLException {
        if (days <= 0) {
            System.out.println("Post retention disabled (data.retention.days=" + days + ").");
            return;
        }
        if (!exists(c, "mention_signals")) {
            System.out.println("Post retention skipped: view mention_signals is missing (whistle-site's sync creates it).");
            return;
        }
        try (Statement st = c.createStatement()) {
            // post_date / created_at / timestamp are local time without zone; published_at has a zone.
            st.execute("CREATE TEMP TABLE purge_mentions ON COMMIT DROP AS " +
                "SELECT m.id, m.platform, m.post_id, m.post_date, m.sentiment, s.excluded_as, " +
                "CASE WHEN length(s.caption_key) >= 30 THEN s.caption_key END AS caption_key " +
                "FROM mentions m JOIN mention_signals s ON s.mention_id = m.id " +
                "WHERE m.post_date < localtimestamp - make_interval(days => " + days + ")");

            // 1. Fold the mentions into the daily archive, per film. copy_no / ledger: same rule as
            //    screenedCounts() (a 30+ letter caption counts once per film, its earliest post first).
            int archived = st.executeUpdate(
                "WITH p AS (SELECT me.managed_entity_id AS entity_id, pm.* FROM purge_mentions pm " +
                "  JOIN mention_entities me ON me.mention_id = pm.id), " +
                "r AS (SELECT p.*, " +
                "  row_number() OVER (PARTITION BY entity_id, coalesce(caption_key, id::text) ORDER BY post_date, id) AS copy_no, " +
                "  EXISTS (SELECT 1 FROM mention_caption_archive a WHERE a.entity_id = p.entity_id AND a.caption_key = p.caption_key) AS seen " +
                "  FROM p) " +
                "INSERT INTO mention_daily_archive (entity_id, day, platform, sentiment, kind, posts) " +
                "SELECT entity_id, post_date::date, platform, sentiment, " +
                "  CASE WHEN excluded_as IS NOT NULL THEN excluded_as WHEN copy_no > 1 OR seen THEN 'copies' ELSE 'genuine' END, " +
                "  count(*) FROM r GROUP BY 1, 2, 3, 4, 5 " +
                "ON CONFLICT (entity_id, day, platform, sentiment, kind) " +
                "DO UPDATE SET posts = mention_daily_archive.posts + EXCLUDED.posts");
            st.executeUpdate(
                "INSERT INTO mention_caption_archive (entity_id, caption_key) " +
                "SELECT DISTINCT me.managed_entity_id, pm.caption_key FROM purge_mentions pm " +
                "JOIN mention_entities me ON me.mention_id = pm.id WHERE pm.caption_key IS NOT NULL " +
                "ON CONFLICT DO NOTHING");

            // 2. Raw rows: count the new ones into collected_post_archive, then remember their ids.
            long rawPurged = 0;
            for (String[] t : RAW_TABLES) {
                String platform = t[0], table = t[1], dateCol = t[2], key = t[3];
                String cutoff = "youtube_comments".equals(table)
                    ? "now() - make_interval(days => " + days + ")"
                    : "localtimestamp - make_interval(days => " + days + ")";
                String due = "((r." + dateCol + " < " + cutoff + " AND r.sentiment_score IS NOT NULL) " +
                    "OR r.id IN (SELECT post_id FROM purge_mentions WHERE platform = '" + platform + "')) " +
                    "AND NOT EXISTS (SELECT 1 FROM purged_posts g WHERE g.platform = '" + platform + "' AND g.post_id = r.id)";
                st.executeUpdate("INSERT INTO collected_post_archive (platform, entity, posts) " +
                    "SELECT '" + key + "', r.entity, count(*) FROM " + table + " r WHERE r.entity IS NOT NULL AND " + due +
                    " GROUP BY r.entity ON CONFLICT (platform, entity) " +
                    "DO UPDATE SET posts = collected_post_archive.posts + EXCLUDED.posts");
                st.executeUpdate("INSERT INTO purged_posts (platform, post_id) SELECT '" + platform + "', r.id FROM " +
                    table + " r WHERE " + due + " ON CONFLICT DO NOTHING");
            }
            st.executeUpdate("INSERT INTO purged_posts (platform, post_id) SELECT platform, post_id FROM purge_mentions " +
                "ON CONFLICT DO NOTHING");

            // 3. Delete. Raw rows by id list also removes copies the collector fetched again.
            st.executeUpdate("DELETE FROM mention_entities WHERE mention_id IN (SELECT id FROM purge_mentions)");
            int mentions = st.executeUpdate("DELETE FROM mentions WHERE id IN (SELECT id FROM purge_mentions)");
            for (String[] t : RAW_TABLES) {
                rawPurged += st.executeUpdate("DELETE FROM " + t[1] + " r USING purged_posts g " +
                    "WHERE g.platform = '" + t[0] + "' AND g.post_id = r.id");
            }
            c.commit();
            System.out.println("Post retention (" + days + " days): deleted " + mentions + " mentions and " + rawPurged +
                " raw posts; " + archived + " daily archive rows written.");
        } catch (SQLException e) {
            c.rollback();
            throw e;
        }
    }

    private static boolean exists(Connection c, String relation) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT to_regclass(?) IS NOT NULL")) {
            ps.setString(1, relation);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getBoolean(1);
            }
        }
    }
}
