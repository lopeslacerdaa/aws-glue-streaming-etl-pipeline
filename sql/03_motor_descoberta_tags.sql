SELECT
    LOWER(TRIM(tag)) AS cluster_tematico,
    COUNT(*) AS total_marcacoes,
    COUNT(DISTINCT user_id) AS usuarios_engajados,
    MIN(title) AS obra_destaque
FROM db_streaming_catalog.curated_tags
GROUP BY LOWER(TRIM(tag))
HAVING COUNT(*) >= 5
   AND COUNT(DISTINCT user_id) >= 3
ORDER BY total_marcacoes DESC, usuarios_engajados DESC
LIMIT 25;
