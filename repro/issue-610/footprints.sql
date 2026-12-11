COPY (
    SELECT p.fid, p.identificatie AS pand_id, p.oorspronkelijkbouwjaar AS construction_year,
           f.fid IS NOT NULL AS in_filtered, r.fid IS NOT NULL AS in_reconstruction,
           w.woningtypering AS staged_type, r.b3_woningtypering AS reconstruction_type,
           encode(ST_AsBinary(p.geometrie), 'hex') AS footprint_wkb
    FROM lvbag.pandactueelbestaand p
    LEFT JOIN reconstruction_input.bag_pandactueelbestaand_filtered f USING (fid)
    LEFT JOIN reconstruction_input.woningtypen w USING (fid)
    LEFT JOIN reconstruction_input.reconstruction_input r USING (fid)
    ORDER BY p.fid
) TO STDOUT WITH (FORMAT CSV, HEADER);
