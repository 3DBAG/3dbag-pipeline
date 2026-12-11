COPY (
    SELECT p.fid, p.identificatie AS pand_id, p.oorspronkelijkbouwjaar AS construction_year,
           f.fid IS NOT NULL AS in_filtered, r.fid IS NOT NULL AS in_reconstruction,
           w.b3_gebouwpositie AS staged_position, w.b3_aantal_vbo AS staged_vbo_count,
           r.b3_gebouwpositie AS reconstruction_position,
           r.b3_aantal_vbo AS reconstruction_vbo_count,
           encode(ST_AsBinary(p.geometrie), 'hex') AS footprint_wkb
    FROM lvbag.pandactueelbestaand p
    LEFT JOIN reconstruction_input.bag_pandactueelbestaand_filtered f USING (fid)
    LEFT JOIN reconstruction_input.bag_building_type w USING (fid)
    LEFT JOIN reconstruction_input.reconstruction_input r USING (fid)
    ORDER BY p.fid
) TO STDOUT WITH (FORMAT CSV, HEADER);
