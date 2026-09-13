-- overall exposure (all addresses within climate risk zones)
SELECT
    COUNT(DISTINCT c.address_id) AS climate_priority_addresses
FROM current_addresses AS c
JOIN climate_risk_zones AS z
    ON ST_Within(c.geometry, z.geom)
WHERE z.status IN ('high', 'moderate');
