-- Include residential neighbors excluded from reconstruction.
CREATE TEMP TABLE residential_buildings ON COMMIT DROP AS
WITH dwelling_counts AS (
    SELECT ref.pand_id AS identificatie, count(DISTINCT vbo.identificatie)::integer AS aantal
    FROM ${bag_vbo} AS vbo
    CROSS JOIN LATERAL unnest(vbo.pandref) AS ref(pand_id)
    WHERE 'woonfunctie' = ANY (vbo.gebruiksdoel)
      AND vbo.status IS NOT NULL
    GROUP BY ref.pand_id
)
SELECT p.fid, d.aantal AS b3_aantal_vbo, p.geometrie, ST_Buffer(p.geometrie, 0.10) AS buffered
FROM ${bag_pand} AS p
JOIN dwelling_counts AS d USING (identificatie)
WHERE d.aantal > 0;

CREATE INDEX ON pg_temp.residential_buildings USING gist (buffered);
ANALYZE pg_temp.residential_buildings;

DROP TABLE IF EXISTS ${new_table} CASCADE;

CREATE TABLE ${new_table} AS
WITH neighbor_pairs AS (
    -- Require at least 3 m of each boundary within 10 cm of the other
    -- footprint. Exclude overlaps over 10% of the smaller footprint.
    SELECT a.fid AS a_fid, b.fid AS b_fid
    FROM pg_temp.residential_buildings AS a
    JOIN pg_temp.residential_buildings AS b
      ON a.fid < b.fid
     AND ST_Intersects(a.buffered, b.buffered)
    WHERE ST_Length(ST_Intersection(ST_Boundary(a.geometrie), b.buffered)) >= 3.0
      AND ST_Length(ST_Intersection(ST_Boundary(b.geometrie), a.buffered)) >= 3.0
      AND ST_Area(ST_Intersection(a.geometrie, b.geometrie))
          <= 0.10 * LEAST(ST_Area(a.geometrie), ST_Area(b.geometrie))
), neighbor_counts AS (
    SELECT endpoint.fid, count(*) AS neighbor_count,
           min(endpoint.neighbor_fid) AS first_neighbor_fid
    FROM neighbor_pairs
    CROSS JOIN LATERAL (VALUES (a_fid, b_fid), (b_fid, a_fid)) AS endpoint(fid, neighbor_fid)
    GROUP BY endpoint.fid
)
SELECT p.identificatie,
       CASE
           WHEN r.fid IS NULL THEN NULL
           WHEN n.neighbor_count IS NULL THEN 'vrijstaand'
           WHEN n.neighbor_count > 1 THEN 'tussen'
           -- With one neighbor each, the two buildings form an isolated pair.
           WHEN neighbor.neighbor_count = 1 THEN 'twee-onder-een-kap'
           ELSE 'hoek'
       END AS b3_gebouwpositie,
       COALESCE(r.b3_aantal_vbo, 0) AS b3_aantal_vbo,
       p.fid
FROM ${bag_pand_filtered} AS p
LEFT JOIN pg_temp.residential_buildings AS r ON r.fid = p.fid
LEFT JOIN neighbor_counts AS n ON n.fid = p.fid
LEFT JOIN neighbor_counts AS neighbor
    ON n.neighbor_count = 1 AND neighbor.fid = n.first_neighbor_fid;

COMMENT ON TABLE ${new_table} IS 'Residential unit counts and positions relative to neighboring residential buildings for filtered BAG buildings.';

ALTER TABLE ${new_table}
    ADD PRIMARY KEY (fid),
    ALTER COLUMN identificatie SET NOT NULL,
    ALTER COLUMN b3_aantal_vbo SET NOT NULL,
    ADD UNIQUE (identificatie);
