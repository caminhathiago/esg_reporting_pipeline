-- lists all addresses with their respecitve flood and heat risk
SELECT
    c.address_id,
    c.street_number,
    c.street_name,
    c.city,
    c.state,

    COALESCE(f.status, 'none') AS flood_risk,
    COALESCE(h.status, 'none') AS heat_risk

FROM current_addresses AS c

LEFT JOIN (
    SELECT
        c1.address_id,
        z.status
    FROM current_addresses AS c1
    JOIN climate_risk_zones AS z
        ON ST_Within(c1.geometry, z.geom)
    WHERE z.risk_type = 'flood'
) AS f
    ON c.address_id = f.address_id

LEFT JOIN (
    SELECT
        c2.address_id,
        z.status
    FROM current_addresses AS c2
    JOIN climate_risk_zones AS z
        ON ST_Within(c2.geometry, z.geom)
    WHERE z.risk_type = 'heat'
) AS h
    ON c.address_id = h.address_id

ORDER BY c.address_id;