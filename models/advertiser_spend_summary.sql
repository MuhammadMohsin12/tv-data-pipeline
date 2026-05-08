-- Advertiser Spend Summary
-- Breaks down advertiser spend by genre and daypart
-- Used for: advertiser reporting, sales team insights

SELECT
    advertiser,
    genre,
    daypart,
    COUNT(broadcast_id)                         AS broadcast_count,
    ROUND(SUM(spend_eur), 2)                    AS total_spend,
    SUM(impressions)                            AS total_impressions,
    ROUND(SUM(spend_eur) / SUM(impressions) * 1000, 2) AS avg_cpm,
    ROUND(AVG(duration_seconds), 1)             AS avg_duration,
    MIN(broadcast_date)                         AS first_broadcast,
    MAX(broadcast_date)                         AS last_broadcast
FROM cleaned_broadcasts
GROUP BY advertiser, genre, daypart
ORDER BY total_spend DESC;
