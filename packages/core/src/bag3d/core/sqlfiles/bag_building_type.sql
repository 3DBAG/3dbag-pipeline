-- Wijklabels uses all residential BAG footprints for the neighborhood,
-- including residential buildings excluded from reconstruction.
CREATE TEMP TABLE woningtypen_residential ON COMMIT DROP AS
WITH residential_ids AS (
    SELECT DISTINCT unnest(pandref) AS identificatie
    FROM ${bag_vbo}
    WHERE 'woonfunctie' = ANY (gebruiksdoel)
      AND status IS NOT NULL
)
SELECT p.fid, p.identificatie, p.geometrie, ST_Buffer(p.geometrie, 0.10) AS buffered
FROM ${bag_pand} AS p
JOIN residential_ids USING (identificatie);

CREATE INDEX ON pg_temp.woningtypen_residential USING gist (buffered);
ANALYZE pg_temp.woningtypen_residential;

DROP TABLE IF EXISTS ${new_table} CASCADE;

CREATE TABLE ${new_table} AS
WITH neighbor_pairs AS (
    -- Require at least 3 m of each boundary within 10 cm of the other
    -- footprint. Exclude overlaps over 10% of the smaller footprint.
    SELECT a.fid AS a_fid, b.fid AS b_fid
    FROM pg_temp.woningtypen_residential AS a
    JOIN pg_temp.woningtypen_residential AS b
      ON a.fid < b.fid
     AND a.identificatie <> b.identificatie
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
           WHEN n.neighbor_count IS NULL THEN 'vrijstaande woning'
           WHEN n.neighbor_count > 1 THEN 'tussenwoning/geschakeld'
           -- With one neighbor each, the two buildings form an isolated pair.
           WHEN neighbor.neighbor_count = 1 THEN 'twee-onder-een-kap'
           ELSE 'hoekwoning'
       END AS woningtypering,
       p.fid
FROM ${bag_pand_filtered} AS p
JOIN ${pand_vbo_single} AS pv USING (identificatie)
LEFT JOIN neighbor_counts AS n ON n.fid = p.fid
LEFT JOIN neighbor_counts AS neighbor
    ON n.neighbor_count = 1 AND neighbor.fid = n.first_neighbor_fid
UNION
SELECT DISTINCT p.identificatie, 'appartement' AS woningtypering, p.fid
FROM ${bag_pand_filtered} AS p
         INNER JOIN ${pand_vbo_multi} AS pv USING (identificatie);

COMMENT ON TABLE ${new_table} IS 'Dwelling types for filtered BAG buildings with residential VBOs. The same 3 m boundary-proximity rule defines building groups and neighbor counts.';

ALTER TABLE ${new_table}
    ADD PRIMARY KEY (fid),
    ALTER COLUMN identificatie SET NOT NULL,
    ADD UNIQUE (identificatie);
