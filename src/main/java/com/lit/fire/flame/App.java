package com.lit.fire.flame;

import java.io.IOException;
import java.io.InputStream;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class App {

    private static final int BATCH_SIZE = 1000;
    // This map acts as a cache of entity_ids by keyword. A single keyword may map to
    // multiple entities (e.g. a newly added entity that shares an existing keyword), so a
    // post matching that keyword must be linked to every one of them via mention_entities.
    private static final Map<String, List<Long>> KEYWORD_TO_IDS_MAP = new HashMap<>();
    // Entity ids by lower-cased managed_entities.name. YouTube comments are saved with the ENTITY
    // NAME in their keyword column (e.g. "O.M: Operation Mole"), not one of the entity's keywords
    // (YouTubeMain runs one combined search per entity), so they are matched on name as well.
    private static final Map<String, List<Long>> NAME_TO_IDS_MAP = new HashMap<>();

    // How often the copy runs (data.copier.interval.minutes in application.properties, default 60).
    // Pass "--once" to run a single copy and exit, as before.
    private static final long DEFAULT_INTERVAL_MINUTES = 60;

    public static void main(String[] args) {
        Properties props = loadProperties();
        boolean once = args.length > 0 && "--once".equals(args[0]);
        if (once) {
            runOnce(props);
            return;
        }
        long interval = DEFAULT_INTERVAL_MINUTES;
        try {
            interval = Long.parseLong(props.getProperty("data.copier.interval.minutes", String.valueOf(DEFAULT_INTERVAL_MINUTES)).trim());
        } catch (NumberFormatException ignored) {
            // keep the default
        }
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        // scheduleWithFixedDelay: a slow copy never overlaps the next one. Each run is wrapped so an
        // error (e.g. the database restarting) is logged and the next run still happens.
        scheduler.scheduleWithFixedDelay(() -> {
            try {
                runOnce(props);
            } catch (Throwable t) {
                System.err.println("[" + Instant.now() + "] Data copy failed: " + t);
            }
        }, 0, interval, TimeUnit.MINUTES);
        System.out.println("DataCopierService running every " + interval + " minute(s).");
    }

    static void runOnce(Properties props) {
        String url = props.getProperty("db.url");
        String user = props.getProperty("db.user");
        String password = props.getProperty("db.password");
        System.out.println("[" + Instant.now() + "] Starting data copy.");

        try (Connection connection = DriverManager.getConnection(url, user, password)) {
            connection.setAutoCommit(false);

            // Reload every run: entities and keywords are added (e.g. "Add to platform") while running.
            KEYWORD_TO_IDS_MAP.clear();
            NAME_TO_IDS_MAP.clear();
            loadEntityKeywords(connection);
            loadEntityNames(connection);
            PostRetention.ensureTables(connection);
            System.out.println("Loaded " + KEYWORD_TO_IDS_MAP.size() + " entity keywords and " + NAME_TO_IDS_MAP.size() + " entity names.");

            transferData(connection, "instagram_posts", "Instagram", "id", "text", "timestamp", "author", "sentiment_score", "keyword", "permalink", "sentiment_category", false);
            transferData(connection, "x_posts", "X", "id", "text", "created_at", "author", "sentiment_score", "keyword", "permalink", "sentiment_category", false);
            transferData(connection, "youtube_comments", "YouTube", "id", "text", "published_at", "author", "sentiment_score", "keyword", "permalink", "sentiment_category", true);
            transferData(connection, "reddit_posts", "Reddit", "id", "text", "created_at", "author", "sentiment_score", "keyword", "permalink", "sentiment_category", false);

            // Posts older than the retention window go, after their counts are archived for the Whistle site.
            PostRetention.purge(connection, retentionDays(props));

            System.out.println("[" + Instant.now() + "] Data consolidation complete.");

        } catch (SQLException e) {
            e.printStackTrace();
        }
    }

    private static int retentionDays(Properties props) {
        try {
            return Integer.parseInt(props.getProperty("data.retention.days", String.valueOf(PostRetention.DEFAULT_DAYS)).trim());
        } catch (NumberFormatException e) {
            return PostRetention.DEFAULT_DAYS;
        }
    }

    private static void loadEntityKeywords(Connection connection) throws SQLException {
        String sql = "SELECT entity_id, keyword FROM entity_keywords";
        try (Statement stmt = connection.createStatement(ResultSet.TYPE_SCROLL_INSENSITIVE, ResultSet.CONCUR_READ_ONLY);
             ResultSet rs = stmt.executeQuery(sql)) {

            rs.last();
            int rowCount = rs.getRow();
            rs.beforeFirst();
            
            System.out.println("Found " + rowCount + " rows in entity_keywords table.");

            while (rs.next()) {
                String keyword = rs.getString("keyword");
                long entityId = rs.getLong("entity_id");
                if (keyword != null) {
                    KEYWORD_TO_IDS_MAP.computeIfAbsent(keyword.toLowerCase(), k -> new ArrayList<>()).add(entityId);
                }
            }
        }
    }

    private static void loadEntityNames(Connection connection) throws SQLException {
        String sql = "SELECT id, name FROM managed_entities";
        try (Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            while (rs.next()) {
                String name = rs.getString("name");
                if (name != null && !name.trim().isEmpty()) {
                    NAME_TO_IDS_MAP.computeIfAbsent(name.trim().toLowerCase(), k -> new ArrayList<>()).add(rs.getLong("id"));
                }
            }
        }
    }

    private static List<Long> getEntityIds(String keyword) {
        if (keyword == null || keyword.trim().isEmpty()) {
            return Collections.emptyList(); // No keyword — nothing to link
        }
        return KEYWORD_TO_IDS_MAP.getOrDefault(keyword.toLowerCase(), Collections.emptyList());
    }

    // YouTube's keyword column holds the entity name for current rows, and a comma-joined keyword
    // list (e.g. "GDN,GDNaidu") for some older ones. Match the whole value and each comma-separated
    // part against both entity keywords and entity names, linking every entity found.
    private static List<Long> getEntityIdsIncludingNames(String keyword) {
        if (keyword == null || keyword.trim().isEmpty()) {
            return Collections.emptyList();
        }
        Set<Long> ids = new LinkedHashSet<>();
        List<String> candidates = new ArrayList<>();
        candidates.add(keyword.trim());
        if (keyword.indexOf(',') >= 0) {
            for (String part : keyword.split(",")) {
                if (!part.trim().isEmpty()) candidates.add(part.trim());
            }
        }
        for (String candidate : candidates) {
            String key = candidate.toLowerCase();
            ids.addAll(KEYWORD_TO_IDS_MAP.getOrDefault(key, Collections.emptyList()));
            ids.addAll(NAME_TO_IDS_MAP.getOrDefault(key, Collections.emptyList()));
        }
        return new ArrayList<>(ids);
    }

    private static void transferData(Connection connection, String sourceTable, String platform,
                                     String idColumn, String textColumn, String dateColumn,
                                     String authorColumn, String sentimentScoreColumn, String keywordColumn, String permalinkColumn, String sentimentCategoryColumn,
                                     boolean matchEntityNames) throws SQLException {
        String selectSql = "SELECT " + idColumn + ", " + textColumn + ", " + dateColumn + ", " +
                           (authorColumn != null ? authorColumn + ", " : "") + sentimentScoreColumn + ", " + keywordColumn + ", " + permalinkColumn + ", " + sentimentCategoryColumn +
                           " FROM " + sourceTable + " r" +
                           // a post already purged (see PostRetention) that the collector fetched again: it is
                           // already counted in the archive, so it must not come back into mentions
                           " WHERE NOT EXISTS (SELECT 1 FROM purged_posts g WHERE g.platform = ? AND g.post_id = r." + idColumn + ")";

        // Upsert the mention itself. A mention is UNIQUE on post_id, so the same post matching
        // a second entity must reuse this row rather than insert a duplicate. RETURNING id gives
        // us the mention's id on both insert and conflict-update, which we then link to entities.
        String upsertSql = "INSERT INTO mentions (platform, post_id, content, post_date, author, sentiment, sentiment_score, permalink, sentiment_category) " +
                           "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT (post_id) DO UPDATE SET " +
                           "sentiment = EXCLUDED.sentiment, " +
                           "sentiment_score = EXCLUDED.sentiment_score, " +
                           "author = COALESCE(mentions.author, EXCLUDED.author), " +
                           "permalink = CASE WHEN mentions.permalink IS NULL AND EXCLUDED.permalink IS NOT NULL THEN EXCLUDED.permalink ELSE mentions.permalink END, " +
                           "sentiment_category = EXCLUDED.sentiment_category " +
                           "RETURNING id";

        // Link the mention to every entity whose keyword it matched. The join table's inverse column
        // is managed_entity_id (see AuraService Mention#managedEntities). ON CONFLICT DO NOTHING keeps
        // this idempotent across re-runs and when the same post matches multiple entities.
        String linkSql = "INSERT INTO mention_entities (mention_id, managed_entity_id) VALUES (?, ?) ON CONFLICT (mention_id, managed_entity_id) DO NOTHING";

        int count = 0;
        int linkCount = 0;
        int skipped = 0;
        try (PreparedStatement selectStmt = connection.prepareStatement(selectSql);
             PreparedStatement upsertStmt = connection.prepareStatement(upsertSql);
             PreparedStatement linkStmt = connection.prepareStatement(linkSql)) {
            selectStmt.setString(1, platform.toUpperCase());
            ResultSet rs = selectStmt.executeQuery();

            while (rs.next()) {
                String keyword = rs.getString(keywordColumn);

                List<Long> entityIds = matchEntityNames ? getEntityIdsIncludingNames(keyword) : getEntityIds(keyword);

                if (entityIds.isEmpty()) { // Skip if keyword matched no entity
                    continue;
                }

                String postId = rs.getString(idColumn);

                int sentimentScore = rs.getInt(sentimentScoreColumn);
                if (sentimentScore <= 0) { // Not scored yet, or not relevant: not copied. Nothing is deleted here;
                    skipped++;              // old posts are removed only by PostRetention.
                    continue;
                }

                // Same bands as the analyser's refinement passes: 75+ positive, 51-74 neutral, 1-50 negative.
                String sentiment;
                if (sentimentScore >= 75) {
                    sentiment = "POSITIVE";
                } else if (sentimentScore <= 50) {
                    sentiment = "NEGATIVE";
                } else {
                    sentiment = "NEUTRAL";
                }
                String sentimentCategory = rs.getString(sentimentCategoryColumn);

                upsertStmt.setString(1, platform.toUpperCase());
                upsertStmt.setString(2, postId);
                upsertStmt.setString(3, rs.getString(textColumn));
                upsertStmt.setTimestamp(4, rs.getTimestamp(dateColumn));
                upsertStmt.setString(5, authorColumn != null ? rs.getString(authorColumn) : null);
                upsertStmt.setString(6, sentiment);
                upsertStmt.setInt(7, sentimentScore);
                upsertStmt.setString(8, rs.getString(permalinkColumn));
                upsertStmt.setString(9, sentimentCategory);

                long mentionId;
                try (ResultSet keyRs = upsertStmt.executeQuery()) {
                    keyRs.next();
                    mentionId = keyRs.getLong(1);
                }

                // Attach this mention to every entity that shares the matched keyword.
                for (Long entityId : entityIds) {
                    linkStmt.setLong(1, mentionId);
                    linkStmt.setLong(2, entityId);
                    linkStmt.addBatch();
                    linkCount++;
                }

                if (++count % BATCH_SIZE == 0) {
                    linkStmt.executeBatch();
                    connection.commit();
                }
            }
            linkStmt.executeBatch(); // Link remaining records
            rs.close();
            connection.commit();
        }
        System.out.println("Transferred " + count + " posts (" + linkCount + " entity links) from " + sourceTable + " (skipped " + skipped + " unscored or irrelevant rows)");
    }

    static Properties loadProperties() {
        Properties props = new Properties();
        try (InputStream input = App.class.getClassLoader().getResourceAsStream("application.properties")) {
            if (input == null) {
                System.out.println("Sorry, unable to find application.properties");
                return props;
            }
            props.load(input);
        } catch (IOException ex) {
            ex.printStackTrace();
        }
        return props;
    }
}
