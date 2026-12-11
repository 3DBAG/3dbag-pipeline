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
WITH clusters AS (
    SELECT fid, ST_ClusterIntersectingWin(buffered) OVER () AS cluster
    FROM pg_temp.woningtypen_residential
), cluster_sizes AS (
    SELECT fid, count(*) OVER (PARTITION BY cluster) AS cluster_size
    FROM clusters
), neighbor_pairs AS (
    -- Require at least 1 m of each boundary within 10 cm of the other
    -- footprint. Exclude overlaps over 10% of the smaller footprint.
    SELECT a.fid AS a_fid, b.fid AS b_fid
    FROM pg_temp.woningtypen_residential AS a
    JOIN pg_temp.woningtypen_residential AS b
      ON a.fid < b.fid
     AND a.identificatie <> b.identificatie
     AND ST_Intersects(a.buffered, b.buffered)
    WHERE ST_Length(ST_Intersection(ST_Boundary(a.geometrie), b.buffered)) >= 1.0
      AND ST_Length(ST_Intersection(ST_Boundary(b.geometrie), a.buffered)) >= 1.0
      AND ST_Area(ST_Intersection(a.geometrie, b.geometrie))
          <= 0.10 * LEAST(ST_Area(a.geometrie), ST_Area(b.geometrie))
), neighbor_counts AS (
    SELECT endpoint.fid, count(*) AS neighbor_count
    FROM neighbor_pairs
    CROSS JOIN LATERAL (VALUES (a_fid), (b_fid)) AS endpoint(fid)
    GROUP BY endpoint.fid
)
SELECT p.identificatie,
       CASE
           WHEN c.cluster_size = 1 THEN 'vrijstaande woning'
           WHEN c.cluster_size = 2 THEN 'twee-onder-een-kap'
           WHEN n.neighbor_count = 1 THEN 'hoekwoning'
           WHEN n.neighbor_count > 1 THEN 'tussenwoning/geschakeld'
           ELSE 'rijwoning'
       END AS woningtypering,
       p.fid
FROM cluster_sizes AS c
JOIN ${bag_pand_filtered} AS p USING (fid)
JOIN ${pand_vbo_single} AS pv USING (identificatie)
LEFT JOIN neighbor_counts AS n USING (fid)
UNION
SELECT DISTINCT p.identificatie, 'appartement' AS woningtypering, p.fid
FROM ${bag_pand_filtered} AS p
         INNER JOIN ${pand_vbo_multi} AS pv USING (identificatie);

COMMENT ON TABLE ${new_table} IS 'Dwelling types for filtered BAG buildings with residential VBOs. Residential BAG footprints are grouped by 10 cm buffers, and neighbors are counted by shared boundary proximity.';

ALTER TABLE ${new_table}
    ADD PRIMARY KEY (fid),
    ALTER COLUMN identificatie SET NOT NULL,
    ADD UNIQUE (identificatie);
