SELECT
    title_id,
    title,
    release_year,
    imdb_id,
    tmdb_id,
    COUNT(DISTINCT session_id) AS quantidade_sessoes,
    ROUND(AVG(rating), 2) AS nota_media,
    CASE
        WHEN COUNT(DISTINCT session_id) >= 27 AND ROUND(AVG(rating), 2) >= 4.0 THEN 'Renovar - Carro-Chefe'
        WHEN COUNT(DISTINCT session_id) BETWEEN 9 AND 26 AND ROUND(AVG(rating), 2) >= 4.0 THEN 'Impulsionar - Joia Oculta'
        WHEN ROUND(AVG(rating), 2) < 3.0 THEN 'Cortar - Baixa Retencao'
        ELSE 'Manter - Catalogo Base'
    END AS acao_negocio
FROM db_streaming_catalog.curated_sessions
GROUP BY title_id, title, release_year, imdb_id, tmdb_id
HAVING COUNT(DISTINCT session_id) >= 9
ORDER BY nota_media DESC
LIMIT 5000;
