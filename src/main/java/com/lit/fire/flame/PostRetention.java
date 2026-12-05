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
 * its daily buzz / sentiment trend, its post counts and its breakdown panels years later.
 *
 * Archive tables (created here if missing):
 *   mention_daily_archive      one row per (entity, day, platform, sentiment, kind) with a post count.
 *                              kind is how whistle-site's sync-aura.mjs screenedCounts() treats the post:
 *                              'genuine', 'promotional', 'irrelevant' (from view mention_signals) or
 *                              'copies' (a caption already counted for that film).
 *   mention_caption_archive    the caption keys (mention_signals.caption_key, 30+ letters) already counted
 *                              per film, so a caption pasted again after its first copy was purged is
 *                              still counted once.
 *   mention_breakdown_archive  posts per (entity, dimension, category, sentiment), plus the sum of their
 *                              sentiment_score. The dimensions are the AuraService panels the site shows:
 *                              'region' (audience-pulse), 'author_type' (author-type-breakdown),
 *                              'content_intent' (content-intent-breakdown), each read from the raw row with
 *                              the latest *_overrides entry winning, and 'review_aspect'
 *                              (review-aspect-breakdown, mentions.review_aspect_category). Same filters as
 *                              AuraService's MentionRepository queries.
 *   mention_views_archive      what AuraService's awareness (findTotalViewsForEntities) summed: X views and
 *                              Instagram views (source_key ''), the biggest subreddit size per community, and
 *                              the YouTube videos commented on (their views stay in youtube_videos).
 *   mention_author_archive     the authors of purged raw posts per entity (matched by entity_keywords, as
 *                              reach-direct does), so unique-people counts still include them.
 *   collected_post_archive     purged raw rows per (platform, entity), the "posts collected" count that
 *                              AuraService's tracked releases report (keys as in its USAGE_TABLES).
 *   purged_posts               ids of every purged post, so a post the collector fetches again is neither
 *                              copied into mentions nor counted a second time, and is deleted again.
 *   archive_meta               'breakdowns_since': when breakdowns started being archived; posts purged
 *                              before it are filled in once from a backup by {@link BreakdownBackfill}.
 *
 * Posts are archived with the classification view mention_signals (whistle-site
 * scripts/sql/mention-signals.sql) gives them, so the score logic lives in one place. Without that view
 * nothing is purged.
 *
 * A mention and its raw row always go in the same run (the raw date and mentions.post_date are in different
 * zones, so either can pass the cutoff first), so the breakdowns, which need both, are always archived.
 * Raw rows that the sentiment analyser has not scored yet (sentiment_score IS NULL) are kept until it has,
 * so a post collected late with an old date is still counted before it goes. youtube_videos is not a post
 * table and is left alone.
 */
final class PostRetention {

    static final int DEFAULT_DAYS = 28;

    /** platform (as in mentions.platform), raw table, date column, AuraService collected key. */
    static final String[][] RAW_TABLES = {
        {"X", "x_posts", "created_at", "x"},
        {"INSTAGRAM", "instagram_posts", "timestamp", "instagram"},
        {"YOUTUBE", "youtube_comments", "published_at", "youtubeComments"},
        {"REDDIT", "reddit_posts", "created_at", "reddit"},
    };

    /** breakdown dimension, override table holding its corrections, raw column. */
    private static final String[][] RAW_DIMENSIONS = {
        {"region", "region_overrides", "predicted_region"},
        {"author_type", "author_type_overrides", "author_type"},
        {"content_intent", "content_intent_overrides", "content_intent"},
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
            st.execute("CREATE TABLE IF NOT EXISTS mention_breakdown_archive (" +
                "entity_id bigint NOT NULL, dimension varchar(16) NOT NULL, category text NOT NULL, " +
                "sentiment varchar(16) NOT NULL, posts integer NOT NULL, score_sum bigint NOT NULL, " +
                "PRIMARY KEY (entity_id, dimension, category, sentiment))");
            st.execute("CREATE TABLE IF NOT EXISTS mention_views_archive (" +
                "entity_id bigint NOT NULL, platform varchar(16) NOT NULL, source_key text NOT NULL, " +
                "views bigint NOT NULL, PRIMARY KEY (entity_id, platform, source_key))");
            st.execute("CREATE TABLE IF NOT EXISTS mention_author_archive (" +
                "entity_id bigint NOT NULL, author text NOT NULL, PRIMARY KEY (entity_id, author))");
            st.execute("CREATE TABLE IF NOT EXISTS collected_post_archive (" +
                "platform varchar(32) NOT NULL, entity text NOT NULL, posts bigint NOT NULL, " +
                "PRIMARY KEY (platform, entity))");
            st.execute("CREATE TABLE IF NOT EXISTS purged_posts (" +
                "platform varchar(16) NOT NULL, post_id varchar(255) NOT NULL, " +
                "purged_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (platform, post_id))");
            st.execute("CREATE TABLE IF NOT EXISTS archive_meta (key text PRIMARY KEY, value text NOT NULL)");
            st.execute("INSERT INTO archive_meta (key, value) VALUES ('breakdowns_since', now()::text) " +
                "ON CONFLICT (key) DO NOTHING");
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
            // 0. Raw rows due by their own date (scored ones only), not purged before.
            st.execute("CREATE TEMP TABLE purge_raw (platform varchar(16) NOT NULL, post_id varchar(255) NOT NULL) ON COMMIT DROP");
            for (String[] t : RAW_TABLES) {
                String platform = t[0], table = t[1], dateCol = t[2];
                // published_at has a zone; the other raw dates are local time without zone
                String cutoff = "youtube_comments".equals(table)
                    ? "now() - make_interval(days => " + days + ")"
                    : "localtimestamp - make_interval(days => " + days + ")";
                st.executeUpdate("INSERT INTO purge_raw SELECT DISTINCT '" + platform + "', r.id FROM " + table + " r " +
                    "WHERE r." + dateCol + " < " + cutoff + " AND r.sentiment_score IS NOT NULL " +
                    "AND NOT EXISTS (SELECT 1 FROM purged_posts g WHERE g.platform = '" + platform + "' AND g.post_id = r.id)");
            }
            st.execute("CREATE INDEX ON purge_raw (platform, post_id)");

            // 1. Mentions due by post_date (local time without zone), or whose raw row is going now.
            st.execute("CREATE TEMP TABLE purge_mentions ON COMMIT DROP AS " +
                "SELECT m.id, m.platform, m.post_id, m.post_date, m.sentiment, m.sentiment_score, m.review_aspect_category, " +
                "s.excluded_as, CASE WHEN length(s.caption_key) >= 30 THEN s.caption_key END AS caption_key " +
                "FROM mentions m JOIN mention_signals s ON s.mention_id = m.id " +
                "WHERE m.post_date < localtimestamp - make_interval(days => " + days + ") " +
                "OR EXISTS (SELECT 1 FROM purge_raw pr WHERE pr.platform = m.platform AND pr.post_id = m.post_id)");
            // ...and their raw rows go with them
            st.executeUpdate("INSERT INTO purge_raw SELECT DISTINCT pm.platform, pm.post_id FROM purge_mentions pm " +
                "WHERE NOT EXISTS (SELECT 1 FROM purge_raw pr WHERE pr.platform = pm.platform AND pr.post_id = pm.post_id) " +
                "AND NOT EXISTS (SELECT 1 FROM purged_posts g WHERE g.platform = pm.platform AND g.post_id = pm.post_id)");
            st.execute("ANALYZE purge_raw");
            st.execute("ANALYZE purge_mentions");

            // 2. Fold the mentions into the daily archive, per film. copy_no / ledger: same rule as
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

            // 3. The breakdown panels, awareness views and reach authors.
            int breakdowns = archiveBreakdowns(st, "");
            archiveViews(st, "");
            archiveAuthors(st, "");

            // 4. Raw rows: count them into collected_post_archive, then remember their ids.
            for (String[] t : RAW_TABLES) {
                String platform = t[0], table = t[1], key = t[3];
                st.executeUpdate("INSERT INTO collected_post_archive (platform, entity, posts) " +
                    "SELECT '" + key + "', r.entity, count(*) FROM " + table + " r " +
                    "JOIN purge_raw pr ON pr.platform = '" + platform + "' AND pr.post_id = r.id " +
                    "WHERE r.entity IS NOT NULL GROUP BY r.entity ON CONFLICT (platform, entity) " +
                    "DO UPDATE SET posts = collected_post_archive.posts + EXCLUDED.posts");
            }
            st.executeUpdate("INSERT INTO purged_posts (platform, post_id) SELECT platform, post_id FROM purge_raw " +
                "ON CONFLICT DO NOTHING");

            // 5. Delete. Raw rows by id list also removes copies the collector fetched again.
            st.executeUpdate("DELETE FROM mention_entities WHERE mention_id IN (SELECT id FROM purge_mentions)");
            int mentions = st.executeUpdate("DELETE FROM mentions WHERE id IN (SELECT id FROM purge_mentions)");
            long rawPurged = 0;
            for (String[] t : RAW_TABLES) {
                rawPurged += st.executeUpdate("DELETE FROM " + t[1] + " r USING purged_posts g " +
                    "WHERE g.platform = '" + t[0] + "' AND g.post_id = r.id");
            }
            c.commit();
            System.out.println("Post retention (" + days + " days): deleted " + mentions + " mentions and " + rawPurged +
                " raw posts; " + archived + " daily and " + breakdowns + " breakdown archive rows written.");
        } catch (SQLException e) {
            c.rollback();
            throw e;
        }
    }

    /**
     * Folds the posts in temp table purge_mentions (id, platform, post_id, sentiment, sentiment_score,
     * review_aspect_category) into mention_breakdown_archive. {@code src} is the schema prefix of the
     * mentions/mention_entities/raw tables the posts are read from ("" for the live ones). Overrides are
     * always read from the live tables: they are never deleted. Returns the rows written.
     */
    static int archiveBreakdowns(Statement st, String src) throws SQLException {
        StringBuilder raw = new StringBuilder();
        for (String[] t : RAW_TABLES) {
            if (raw.length() > 0) raw.append(" UNION ALL ");
            raw.append("SELECT p.entity_id, p.id AS mention_id, p.sentiment, r.predicted_region, r.author_type, r.content_intent " +
                "FROM p JOIN " + src + t[1] + " r ON p.platform = '" + t[0] + "' AND r.id = p.post_id");
        }
        StringBuilder dims = new StringBuilder();
        for (String[] d : RAW_DIMENSIONS) {
            dims.append("SELECT entity_id, '" + d[0] + "' AS dimension, " +
                "COALESCE((SELECT o.new_category FROM " + d[1] + " o WHERE o.mention_id = raw.mention_id " +
                "ORDER BY o.created_at DESC LIMIT 1), raw." + d[2] + ") AS category, sentiment, 0 AS score FROM raw UNION ALL ");
        }
        dims.append("SELECT entity_id, 'review_aspect', review_aspect_category, sentiment, coalesce(sentiment_score, 0) FROM p " +
            "WHERE review_aspect_category IS NOT NULL");
        return st.executeUpdate(
            "WITH p AS (SELECT me.managed_entity_id AS entity_id, pm.* FROM purge_mentions pm " +
            "  JOIN " + src + "mention_entities me ON me.mention_id = pm.id), " +
            "raw AS (" + raw + "), " +
            "d AS (" + dims + ") " +
            "INSERT INTO mention_breakdown_archive (entity_id, dimension, category, sentiment, posts, score_sum) " +
            "SELECT entity_id, dimension, category, coalesce(sentiment, ''), count(*), sum(score) FROM d " +
            "WHERE category IS NOT NULL AND (dimension = 'review_aspect' OR lower(category) <> 'irrelevant') " +
            "GROUP BY 1, 2, 3, 4 " +
            "ON CONFLICT (entity_id, dimension, category, sentiment) DO UPDATE SET " +
            "posts = mention_breakdown_archive.posts + EXCLUDED.posts, " +
            "score_sum = mention_breakdown_archive.score_sum + EXCLUDED.score_sum");
    }

    /** Folds purge_mentions into mention_views_archive, as AuraService's findTotalViewsForEntities counts views. */
    static void archiveViews(Statement st, String src) throws SQLException {
        String p = "WITH p AS (SELECT me.managed_entity_id AS entity_id, pm.platform, pm.post_id FROM purge_mentions pm " +
            "  JOIN " + src + "mention_entities me ON me.mention_id = pm.id) ";
        String upsert = "INSERT INTO mention_views_archive (entity_id, platform, source_key, views) ";
        st.executeUpdate(p + upsert +
            "SELECT p.entity_id, 'X', '', coalesce(sum(r.views_count), 0) FROM p JOIN " + src + "x_posts r " +
            "ON p.platform = 'X' AND r.id = p.post_id WHERE r.author_type IS DISTINCT FROM 'irrelevant' GROUP BY 1 " +
            "UNION ALL " +
            "SELECT p.entity_id, 'INSTAGRAM', '', coalesce(sum(COALESCE(NULLIF(r.views, 0), COALESCE(r.like_count, 0) + COALESCE(r.comments_count, 0))), 0) " +
            "FROM p JOIN " + src + "instagram_posts r ON p.platform = 'INSTAGRAM' AND r.id = p.post_id " +
            "WHERE r.author_type IS DISTINCT FROM 'irrelevant' GROUP BY 1 " +
            "ON CONFLICT (entity_id, platform, source_key) DO UPDATE SET views = mention_views_archive.views + EXCLUDED.views");
        st.executeUpdate(p + upsert +
            "SELECT p.entity_id, 'REDDIT', coalesce(r.community_name, ''), coalesce(max(r.subreddit_subscribers), 0) " +
            "FROM p JOIN " + src + "reddit_posts r ON p.platform = 'REDDIT' AND r.id = p.post_id " +
            "WHERE r.author_type IS DISTINCT FROM 'irrelevant' GROUP BY 1, 2, 3 " +
            "ON CONFLICT (entity_id, platform, source_key) DO UPDATE SET views = GREATEST(mention_views_archive.views, EXCLUDED.views)");
        st.executeUpdate(p + upsert +
            "SELECT DISTINCT p.entity_id, 'YOUTUBE', r.video_id, 0 " +
            "FROM p JOIN " + src + "youtube_comments r ON p.platform = 'YOUTUBE' AND r.id = p.post_id " +
            "WHERE r.author_type IS DISTINCT FROM 'irrelevant' AND r.video_id IS NOT NULL " +
            "ON CONFLICT (entity_id, platform, source_key) DO NOTHING");
    }

    /** Folds the authors of the raw rows in temp table purge_raw into mention_author_archive, as reach-direct matches them. */
    static void archiveAuthors(Statement st, String src) throws SQLException {
        StringBuilder sql = new StringBuilder("INSERT INTO mention_author_archive (entity_id, author) SELECT DISTINCT entity_id, author FROM (");
        for (int i = 0; i < RAW_TABLES.length; i++) {
            String[] t = RAW_TABLES[i];
            if (i > 0) sql.append(" UNION ALL ");
            sql.append("SELECT ek.entity_id, r.author FROM " + src + t[1] + " r " +
                "JOIN purge_raw pr ON pr.platform = '" + t[0] + "' AND pr.post_id = r.id " +
                "JOIN entity_keywords ek ON lower(r.keyword) = lower(ek.keyword) " +
                "WHERE r.author IS NOT NULL AND r.author_type IS DISTINCT FROM 'irrelevant'");
        }
        sql.append(") a ON CONFLICT DO NOTHING");
        st.executeUpdate(sql.toString());
    }

    static boolean exists(Connection c, String relation) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement("SELECT to_regclass(?) IS NOT NULL")) {
            ps.setString(1, relation);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getBoolean(1);
            }
        }
    }
}
