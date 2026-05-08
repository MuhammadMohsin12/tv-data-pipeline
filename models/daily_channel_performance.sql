-- Daily Channel Performance
-- Aggregates broadcast metrics per channel per day
-- Used for: channel performance dashboards, trend analysis

SELECT
    broadcast_date,
    channel,
    COUNT(broadcast_id)                         AS broadcast_count,
    COUNT(DISTINCT advertiser)                  AS unique_advertisers,
    ROUND(SUM(spend_eur), 2)                    AS total_spend,
    SUM(impressions)                            AS total_impressions,
    ROUND(SUM(spend_eur) / SUM(impressions) * 1000, 2) AS avg_cpm,
    ROUND(AVG(duration_seconds), 1)             AS avg_duration,
    ROUND(SUM(spend_eur) / COUNT(broadcast_id), 2) AS avg_spend_per_spot
FROM cleaned_broadcasts
GROUP BY broadcast_date, channel
ORDER BY broadcast_date, total_spend DESC;
