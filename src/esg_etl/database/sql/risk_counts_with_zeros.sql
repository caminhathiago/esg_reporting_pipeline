-- address count for each risk_type and status (with zeros)

WITH risk_categories AS (
    SELECT *
    FROM (
        VALUES
            ('flood', 'high'),
            ('flood', 'moderate'),
            ('flood', 'low'),
            ('heat', 'high'),
            ('heat', 'moderate'),
            ('heat', 'low')
    ) AS r(risk_type, status)
),

risk_counts AS (
    SELECT
        z.risk_type,
        z.status,
        COUNT(DISTINCT c.address_id) AS address_count
    FROM current_addresses AS c
    JOIN climate_risk_zones AS z
        ON ST_Within(c.geometry, z.geom)
    GROUP BY
        z.risk_type,
        z.status
)

SELECT
    r.risk_type,
    r.status,
    COALESCE(rc.address_count, 0) AS address_count
FROM risk_categories AS r
LEFT JOIN risk_counts AS rc
    ON r.risk_type = rc.risk_type
   AND r.status = rc.status
ORDER BY
    r.risk_type,
    CASE r.status
        WHEN 'high' THEN 1
        WHEN 'moderate' THEN 2
        WHEN 'low' THEN 3
    END;