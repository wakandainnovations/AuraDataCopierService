package com.lit.fire.flame;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Moves posts older than the retention window (data.retention.days, default 28) out of `mentions`
 * (+ `mention_entities`) and the collector's raw tables into `<table>_history` copies that keep every
 * column except the post's text and links (see {@link #HISTORY_TABLES}), after first folding them into small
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
    /** How long an old post that was never scored is kept after collection, for the analyser to score it. */
    static final String UNSCORED_GRACE = "1 day";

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

    /**
     * Post tables whose purged rows are kept in a {@code <table>_history} copy, without the columns listed:
     * the post's own text and its links (post permalink, Instagram media/video URLs). Everything else (ids,
     * author, dates, sentiment, engagement, classification, entity links) is kept, so per-author, per-language
     * and per-day analysis still works on old posts. A history table gains any column later added to its live
     * table, except these.
     */
    static final String[][] HISTORY_TABLES = {
        {"mentions", "id", "content,permalink"},
        {"mention_entities", "mention_id,managed_entity_id", ""},
        {"x_posts", "id", "text,permalink"},
        {"instagram_posts", "id", "text,permalink,media_url,video_url"},
        {"youtube_comments", "id", "text,permalink"},
        {"reddit_posts", "id", "title,text,permalink"},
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
            // When each raw post was collected (the collector doesn't record it; the default fills it in), so an
            // old post that was never scored can be purged once the analyser has had UNSCORED_GRACE to score it.
            for (String[] t : RAW_TABLES) {
                st.execute("ALTER TABLE " + t[1] + " ADD COLUMN IF NOT EXISTS collected_at timestamptz DEFAULT now()");
            }
            ensureHistoryTables(c, st);
        }
        c.commit();
    }

    private static void ensureHistoryTables(Connection c, Statement st) throws SQLException {
        for (String[] h : HISTORY_TABLES) {
            String table = h[0], history = table + "_history";
            boolean created = !exists(c, history);
            if (created) st.execute("CREATE TABLE " + history + " (archived_at timestamptz NOT NULL DEFAULT now())");
            // Add the live table's columns the history lacks (all of them, the first time), minus the dropped ones.
            List<String> dropped = Arrays.asList(h[2].split(","));
            try (PreparedStatement ps = c.prepareStatement(
                    "SELECT a.attname, format_type(a.atttypid, a.atttypmod) FROM pg_attribute a " +
                    "WHERE a.attrelid = ?::regclass AND a.attnum > 0 AND NOT a.attisdropped " +
                    "AND a.attname NOT IN (SELECT b.attname FROM pg_attribute b WHERE b.attrelid = ?::regclass " +
                    "AND b.attnum > 0 AND NOT b.attisdropped) ORDER BY a.attnum")) {
                ps.setString(1, table);
                ps.setString(2, history);
                List<String> add = new ArrayList<>();
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        if (!dropped.contains(rs.getString(1))) add.add("ADD COLUMN \"" + rs.getString(1) + "\" " + rs.getString(2));
                    }
                }
                if (!add.isEmpty()) st.execute("ALTER TABLE " + history + " " + String.join(", ", add));
            }
            if (created) {
                st.execute("ALTER TABLE " + history + " ADD PRIMARY KEY (" + h[1] + ")");
            }
            // The history is read the way the live tables are: the same indexes (bar the primary key, and any
            // on a dropped column), plus mentions by date.
            try (PreparedStatement ps = c.prepareStatement(
                    "SELECT indexdef FROM pg_indexes WHERE schemaname = 'public' AND tablename = ? " +
                    "AND indexname NOT LIKE '%pkey' AND indexname NOT LIKE 'pk\\_%'")) {
                ps.setString(1, table);
                try (ResultSet rs = ps.executeQuery()) {
                    List<String> defs = new ArrayList<>();
                    while (rs.next()) defs.add(rs.getString(1));
                    for (String def : defs) {
                        String cols = def.substring(def.indexOf(" USING "));
                        boolean usesDropped = false;
                        for (String d : dropped) if (!d.isEmpty() && cols.matches("(?s).*\\b" + d + "\\b.*")) usesDropped = true;
                        if (usesDropped) continue;
                        String name = def.replaceFirst("(?s)^CREATE (UNIQUE )?INDEX (\\S+) .*", "$2") + "_hist";
                        // Unique indexes are kept unique only where the live one was keyed on the post id.
                        String unique = def.startsWith("CREATE UNIQUE") && cols.contains("post_id") ? "UNIQUE " : "";
                        st.execute("CREATE " + unique + "INDEX IF NOT EXISTS " + name + " ON " + history + cols);
                    }
                }
            }
            if ("mentions".equals(table)) st.execute("CREATE INDEX IF NOT EXISTS mentions_history_post_date ON mentions_history (post_date)");
        }
        ensureAllViews(c, st);
    }

    /**
     * Views {@code <table>_all}: the live table and its history as one, for reads that should span all time
     * (counts, trends, spreaders). They have the live table's columns in its order, so {@code m.*} reads work;
     * text and link columns are NULL for history rows. Each is a plain UNION ALL, with no filter on either side:
     * only then does Postgres push a caller's join and WHERE (by entity, by post id) into both tables' indexes;
     * a NOT EXISTS against history made it read both tables whole on every query (50x slower). A post is never
     * in both: a purged post is not copied into mentions again, and a raw post the collector fetches again is
     * deleted by the next purge (step 6), so at most it counts twice for under an hour.
     */
    private static void ensureAllViews(Connection c, Statement st) throws SQLException {
        for (String[] h : HISTORY_TABLES) {
            String table = h[0], history = table + "_history";
            List<String> live = new ArrayList<>(), hist = new ArrayList<>();
            try (PreparedStatement ps = c.prepareStatement(
                    "SELECT a.attname, format_type(a.atttypid, a.atttypmod), " +
                    "EXISTS (SELECT 1 FROM pg_attribute b WHERE b.attrelid = ?::regclass AND b.attname = a.attname " +
                    "AND b.attnum > 0 AND NOT b.attisdropped) " +
                    "FROM pg_attribute a WHERE a.attrelid = ?::regclass AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum")) {
                ps.setString(1, history);
                ps.setString(2, table);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        String col = "\"" + rs.getString(1) + "\"";
                        live.add("r." + col);
                        hist.add(rs.getBoolean(3) ? "h." + col : "NULL::" + rs.getString(2) + " AS " + col);
                    }
                }
            }
            st.execute("CREATE OR REPLACE VIEW " + table + "_all AS " +
                "SELECT " + String.join(", ", live) + " FROM " + table + " r " +
                "UNION ALL SELECT " + String.join(", ", hist) + " FROM " + history + " h");
        }
    }

    /** Columns a history table shares with its live table: the ones copied into it. */
    private static String historyColumns(Connection c, String table) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(
                "SELECT string_agg('\"' || a.attname || '\"', ', ' ORDER BY a.attnum) FROM pg_attribute a " +
                "WHERE a.attrelid = ?::regclass AND a.attnum > 0 AND NOT a.attisdropped AND a.attname <> 'archived_at'")) {
            ps.setString(1, table + "_history");
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getString(1);
            }
        }
    }

    /**
     * Copies the posts in temp tables purge_mentions (id) and purge_raw (platform, post_id) into the history
     * tables, without their text and links. {@code src} is the schema prefix the rows are read from ("" for the
     * live tables). A row already in history is left as it is. Returns the mentions copied.
     */
    static int archiveHistory(Statement st, String src) throws SQLException {
        Connection c = st.getConnection();
        String cols = historyColumns(c, "mentions");
        int mentions = st.executeUpdate("INSERT INTO mentions_history (" + cols + ") SELECT " + cols +
            " FROM " + src + "mentions WHERE id IN (SELECT id FROM purge_mentions) ON CONFLICT DO NOTHING");
        cols = historyColumns(c, "mention_entities");
        st.executeUpdate("INSERT INTO mention_entities_history (" + cols + ") SELECT " + cols +
            " FROM " + src + "mention_entities WHERE mention_id IN (SELECT id FROM purge_mentions) ON CONFLICT DO NOTHING");
        for (String[] t : RAW_TABLES) {
            String platform = t[0], table = t[1];
            cols = historyColumns(c, table);
            String prefixed = "r." + cols.replace(", ", ", r.");
            st.executeUpdate("INSERT INTO " + table + "_history (" + cols + ") SELECT " + prefixed +
                " FROM " + src + table + " r JOIN purge_raw pr ON pr.platform = '" + platform + "' AND pr.post_id = r.id " +
                "ON CONFLICT DO NOTHING");
        }
        return mentions;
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
            // 0. Raw rows due by their own date, not purged before. Unscored ones too (the privacy page promises
            //    text and links go after the retention window), but only once they've been collected for
            //    UNSCORED_GRACE, so a post fetched when it's already old still gets a chance to be scored.
            st.execute("CREATE TEMP TABLE purge_raw (platform varchar(16) NOT NULL, post_id varchar(255) NOT NULL) ON COMMIT DROP");
            for (String[] t : RAW_TABLES) {
                String platform = t[0], table = t[1], dateCol = t[2];
                // published_at has a zone; the other raw dates are local time without zone
                String cutoff = "youtube_comments".equals(table)
                    ? "now() - make_interval(days => " + days + ")"
                    : "localtimestamp - make_interval(days => " + days + ")";
                st.executeUpdate("INSERT INTO purge_raw SELECT DISTINCT '" + platform + "', r.id FROM " + table + " r " +
                    "WHERE r." + dateCol + " < " + cutoff + " " +
                    "AND (r.sentiment_score IS NOT NULL OR r.collected_at < now() - interval '" + UNSCORED_GRACE + "') " +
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

            // 5. Keep the posts themselves, minus their text and links, in the *_history tables.
            int kept = archiveHistory(st, "");

            // 6. Delete. Raw rows by id list also removes copies the collector fetched again.
            st.executeUpdate("DELETE FROM mention_entities WHERE mention_id IN (SELECT id FROM purge_mentions)");
            int mentions = st.executeUpdate("DELETE FROM mentions WHERE id IN (SELECT id FROM purge_mentions)");
            long rawPurged = 0;
            for (String[] t : RAW_TABLES) {
                rawPurged += st.executeUpdate("DELETE FROM " + t[1] + " r USING purged_posts g " +
                    "WHERE g.platform = '" + t[0] + "' AND g.post_id = r.id");
            }
            c.commit();
            System.out.println("Post retention (" + days + " days): moved " + mentions + " mentions (" + kept +
                " new to mentions_history) and " + rawPurged + " raw posts to history without text and links; " +
                archived + " daily and " + breakdowns + " breakdown archive rows written.");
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
