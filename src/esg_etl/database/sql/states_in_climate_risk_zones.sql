-- returns which states contain climate risk zones
SELECT s.state_code
FROM us_states AS s 
JOIN climate_risk_zones AS z
    ON ST_Contains(z.geom, s.geom);