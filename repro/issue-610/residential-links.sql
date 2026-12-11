COPY (
    SELECT refs.pand_id, v.identificatie AS vbo_id, cardinality(v.pandref) AS pand_refs,
           cardinality(v.gebruiksdoel) AS use_types
    FROM lvbag.verblijfsobjectactueelbestaand v
    CROSS JOIN LATERAL unnest(v.pandref) AS refs(pand_id)
    WHERE v.status IS NOT NULL AND 'woonfunctie' = ANY(v.gebruiksdoel)
) TO STDOUT WITH (FORMAT CSV, HEADER);
