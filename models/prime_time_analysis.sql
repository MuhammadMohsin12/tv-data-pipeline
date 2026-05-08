-- Prime Time Analysis
-- Compares prime time vs off-peak performance per channel
-- Used for: pricing strategy, sales optimization

WITH broadcast_classified AS (
    SELECT
        *,
        CASE
            WHEN daypart = 'prime_time' THEN 'prime_time'
            ELSE 'off_peak'
        END AS time_slot
    FROM cleaned_broadcasts
)

SELECT
    channel,
    time_slot,
    COUNT(broadcast_id)                         AS broadcast_count,
    COUNT(DISTINCT advertiser)                  AS unique_advertisers,
    ROUND(SUM(spend_eur), 2)                    AS total_spend,
    SUM(impressions)                            AS total_impressions,
    ROUND(SUM(spend_eur) / SUM(impressions) * 1000, 2) AS avg_cpm,
    ROUND(AVG(duration_seconds), 1)             AS avg_duration,
    ROUND(
        SUM(spend_eur) * 100.0 /
        SUM(SUM(spend_eur)) OVER (PARTITION BY channel),
        1
    )                                           AS spend_share_pct
FROM broadcast_classified
GROUP BY channel, time_slot
ORDER BY channel, time_slot;
