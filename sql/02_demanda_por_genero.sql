SELECT
    genre AS genero,
    COUNT(DISTINCT s.title_id) AS qtd_titulos,
    COUNT(s.session_id) AS volume_consumo,
    ROUND(AVG(s.rating), 2) AS nota_media
FROM db_streaming_catalog.curated_sessions s
CROSS JOIN UNNEST(s.genres) AS t(genre)
GROUP BY genre
ORDER BY volume_consumo DESC;
