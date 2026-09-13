-- address count for each risk_type and status (no zeros) 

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
ORDER BY
    z.risk_type,
    z.status;