SELECT
    year AS ano_evento,
    COUNT(DISTINCT user_id) AS usuarios_ativos,
    COUNT(DISTINCT session_id) AS total_sessoes,
    ROUND(AVG(rating), 2) AS nota_media_anual
FROM db_streaming_catalog.curated_sessions
WHERE year >= '2005'
GROUP BY year
ORDER BY ano_evento DESC;
