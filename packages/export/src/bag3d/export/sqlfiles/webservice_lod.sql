BEGIN;

CREATE INDEX ON ${semantics} (geometry_lod, cityobject_id, geometry_id, primitive_ix, id)
    WHERE semantic_type = 'RoofSurface' AND geometry_lod IN ('1.2', '1.3', '2.2');
CREATE INDEX ON ${cityobject_hierarchy} (child_id);
CREATE INDEX ON ${building_multisurface_lod0} (cityobject_id);

/* Resolve each roof-bearing part once, including parts without a matching Building. */
CREATE TEMP TABLE roof_buildings ON COMMIT DROP AS
SELECT parts.cityobject_id AS part_id, min(b.id) AS building_id, count(b.id) AS parent_count
FROM (
    SELECT DISTINCT cityobject_id
    FROM ${semantics}
    WHERE semantic_type = 'RoofSurface' AND geometry_lod IN ('1.2', '1.3', '2.2')
) AS parts
LEFT JOIN ${cityobject_hierarchy} AS h ON h.child_id = parts.cityobject_id
LEFT JOIN ${building_multisurface_lod0} AS b
    ON b.cityobject_id = h.parent_id AND b.cityobject_type = 'Building'
GROUP BY parts.cityobject_id;

DO $check_parents$
DECLARE
    bad_part record;
BEGIN
    SELECT part_id, parent_count INTO bad_part
    FROM roof_buildings
    WHERE parent_count <> 1 OR part_id !~ '-[0-9]+$'
    LIMIT 1;
    IF FOUND THEN
        RAISE EXCEPTION 'Roof-bearing part % has % LoD0 Building matches or lacks a numeric part suffix',
            bad_part.part_id, bad_part.parent_count;
    END IF;
END
$check_parents$;
ALTER TABLE roof_buildings ADD PRIMARY KEY (part_id);
ANALYZE roof_buildings;

CREATE TEMP VIEW webservice_roofs AS
SELECT
    s.id::integer AS fid,
    s.attribute__b3_azimut::double precision AS b3_azimut,
    s.attribute__b3_z_dak_50p::double precision AS b3_h_50p,
    s.attribute__b3_z_dak_70p::double precision AS b3_h_70p,
    s.attribute__b3_z_max::double precision AS b3_h_max,
    s.attribute__b3_z_dak_min::double precision AS b3_h_min,
    s.attribute__b3_hellingshoek::double precision AS b3_hellingshoek,
    (s.attribute__b3_op_bag_lijnstuk <> 0) AS b3_op_bag_lijnstuk,
    s.attribute__b3_overbouw_betrouwbaarheidsscore::double precision AS b3_overbouw_betrouwbaarheidsscore,
    s.attribute__b3_overbouw_hoogtebron::text AS b3_overbouw_hoogtebron,
    (s.attribute__b3_overbouw_is_doorgang <> 0) AS b3_overbouw_is_doorgang,
    row_number() OVER (
        PARTITION BY s.geometry_lod, s.cityobject_id
        ORDER BY s.geometry_id, s.primitive_ix, s.id
    ) - 1 AS b3_dd_id,
    b.attribute__identificatie::text AS identificatie,
    substring(s.cityobject_id FROM '-([0-9]+)$')::bigint AS b3_pand_deel_id,
    ST_Transform(ST_Force2D(s.geom), 28992)::geometry(Polygon, 28992) AS geom,
    b.attribute__b3_bag_bag_overlap::double precision AS b3_bag_bag_overlap,
    b.attribute__b3_n_vlakken::bigint AS b3_n_vlakken,
    (b.attribute__b3_pw_onvoldoende <> 0) AS b3_pw_onvoldoende,
    b.attribute__b3_t_run::double precision AS b3_t_run,
    b.attribute__b3_z_nok::double precision AS b3_h_nok,
    b.attribute__b3_h_gebouw::double precision AS b3_h_gebouw,
    b.attribute__b3_n_nok::bigint AS b3_n_nok,
    b.attribute__b3_extrusie::text AS b3_extrusie,
    (b.attribute__b3_is_glas_dak <> 0) AS b3_is_glas_dak,
    b.attribute__b3_dak_type::text AS b3_dak_type,
    b.attribute__b3_z_maaiveld::double precision AS b3_h_maaiveld,
    (b.attribute__b3_kas_warenhuis <> 0) AS b3_kas_warenhuis,
    (b.attribute__b3_mutatie_ahn3_ahn4 <> 0) AS b3_mutatie_ahn3_ahn4,
    (b.attribute__b3_mutatie_ahn4_ahn5 <> 0) AS b3_mutatie_ahn4_ahn5,
    (b.attribute__b3_mutatie_ahn5_ahn6 <> 0) AS b3_mutatie_ahn5_ahn6,
    b.attribute__b3_nodata_fractie_ahn3::double precision AS b3_nodata_fractie_ahn3,
    b.attribute__b3_nodata_fractie_ahn4::double precision AS b3_nodata_fractie_ahn4,
    b.attribute__b3_nodata_fractie_ahn5::double precision AS b3_nodata_fractie_ahn5,
    b.attribute__b3_nodata_fractie_ahn6::double precision AS b3_nodata_fractie_ahn6,
    b.attribute__b3_nodata_radius_ahn3::double precision AS b3_nodata_radius_ahn3,
    b.attribute__b3_nodata_radius_ahn4::double precision AS b3_nodata_radius_ahn4,
    b.attribute__b3_nodata_radius_ahn5::double precision AS b3_nodata_radius_ahn5,
    b.attribute__b3_nodata_radius_ahn6::double precision AS b3_nodata_radius_ahn6,
    b.attribute__b3_opp_buitenmuur::double precision AS b3_opp_buitenmuur,
    b.attribute__b3_opp_dak_plat::double precision AS b3_opp_dak_plat,
    b.attribute__b3_opp_dak_schuin::double precision AS b3_opp_dak_schuin,
    b.attribute__b3_opp_grond::double precision AS b3_opp_grond,
    b.attribute__b3_opp_scheidingsmuur::double precision AS b3_opp_scheidingsmuur,
    b.attribute__b3_puntdichtheid_ahn3::double precision AS b3_puntdichtheid_ahn3,
    b.attribute__b3_puntdichtheid_ahn4::double precision AS b3_puntdichtheid_ahn4,
    b.attribute__b3_puntdichtheid_ahn5::double precision AS b3_puntdichtheid_ahn5,
    b.attribute__b3_puntdichtheid_ahn6::double precision AS b3_puntdichtheid_ahn6,
    b.attribute__b3_pw_bron::text AS b3_pw_bron,
    b.attribute__b3_pw_datum::double precision AS b3_pw_datum,
    b.attribute__b3_pw_selectie_reden::text AS b3_pw_selectie_reden,
    b.attribute__b3_rmse_lod12::double precision AS b3_rmse_lod12,
    b.attribute__b3_rmse_lod13::double precision AS b3_rmse_lod13,
    b.attribute__b3_rmse_lod22::double precision AS b3_rmse_lod22,
    b.attribute__b3_val3dity_lod12::text AS b3_val3dity_lod12,
    b.attribute__b3_val3dity_lod13::text AS b3_val3dity_lod13,
    b.attribute__b3_val3dity_lod22::text AS b3_val3dity_lod22,
    b.attribute__b3_volume_lod12::double precision AS b3_volume_lod12,
    b.attribute__b3_volume_lod13::double precision AS b3_volume_lod13,
    b.attribute__b3_volume_lod22::double precision AS b3_volume_lod22,
    b.attribute__b3_bouwlagen::double precision AS b3_bouwlagen,
    (b.attribute__b3_kwaliteitsindicator <> 0) AS b3_kwaliteitsindicator,
    (b.attribute__b3_bevat_overbouw <> 0) AS b3_bevat_overbouw,
    b.attribute__b3_aantal_vbo::bigint AS b3_aantal_vbo,
    b.attribute__b3_gebouwpositie::text AS b3_gebouwpositie,
    b.attribute__begingeldigheid::text AS begingeldigheid,
    b.attribute__documentdatum::text AS documentdatum,
    b.attribute__documentnummer::text AS documentnummer,
    b.attribute__eindgeldigheid::text AS eindgeldigheid,
    b.attribute__eindregistratie::text AS eindregistratie,
    b.attribute__geconstateerd::boolean AS geconstateerd,
    b.attribute__oorspronkelijkbouwjaar::double precision AS oorspronkelijkbouwjaar,
    b.attribute__status::text AS status,
    b.attribute__tijdstipeindregistratielv::text AS tijdstipeindregistratielv,
    b.attribute__tijdstipinactief::text AS tijdstipinactief,
    b.attribute__tijdstipinactieflv::text AS tijdstipinactieflv,
    b.attribute__tijdstipnietbaglv::text AS tijdstipnietbaglv,
    b.attribute__tijdstipregistratie::text AS tijdstipregistratie,
    b.attribute__tijdstipregistratielv::text AS tijdstipregistratielv,
    b.attribute__voorkomenidentificatie::double precision AS voorkomenidentificatie,
    s.geometry_lod
FROM ${semantics} AS s
JOIN roof_buildings AS parents ON parents.part_id = s.cityobject_id
JOIN ${building_multisurface_lod0} AS b ON b.id = parents.building_id
WHERE s.semantic_type = 'RoofSurface' AND s.geometry_lod IN ('1.2', '1.3', '2.2');

CREATE TABLE ${lod12_2d} AS SELECT * FROM webservice_roofs WHERE geometry_lod = '1.2';
CREATE TABLE ${lod13_2d} AS SELECT * FROM webservice_roofs WHERE geometry_lod = '1.3';
CREATE TABLE ${lod22_2d} AS SELECT * FROM webservice_roofs WHERE geometry_lod = '2.2';
DROP VIEW webservice_roofs;

DO $check_counts$
DECLARE
    expected record;
BEGIN
    SELECT
        count(*) FILTER (WHERE geometry_lod = '1.2') AS lod12,
        count(*) FILTER (WHERE geometry_lod = '1.3') AS lod13,
        count(*) FILTER (WHERE geometry_lod = '2.2') AS lod22
    INTO expected
    FROM ${semantics}
    WHERE semantic_type = 'RoofSurface' AND geometry_lod IN ('1.2', '1.3', '2.2');

    IF expected.lod12 <> (SELECT count(*) FROM ${lod12_2d})
        OR expected.lod13 <> (SELECT count(*) FROM ${lod13_2d})
        OR expected.lod22 <> (SELECT count(*) FROM ${lod22_2d}) THEN
        RAISE EXCEPTION 'Publication must preserve the roof counts: LoD 1.2 = %, LoD 1.3 = %, LoD 2.2 = %',
            expected.lod12, expected.lod13, expected.lod22;
    END IF;
END
$check_counts$;

ALTER TABLE ${lod12_2d}
    DROP COLUMN geometry_lod, DROP COLUMN b3_azimut, DROP COLUMN b3_hellingshoek,
    ADD PRIMARY KEY (fid);
ALTER TABLE ${lod13_2d}
    DROP COLUMN geometry_lod, DROP COLUMN b3_azimut, DROP COLUMN b3_hellingshoek,
    ADD PRIMARY KEY (fid);
ALTER TABLE ${lod22_2d} DROP COLUMN geometry_lod, ADD PRIMARY KEY (fid);

CREATE INDEX ON ${lod12_2d} USING gist (geom);
CREATE INDEX ON ${lod13_2d} USING gist (geom);
CREATE INDEX ON ${lod22_2d} USING gist (geom);
CREATE INDEX ON ${lod12_2d} (identificatie);
CREATE INDEX ON ${lod13_2d} (identificatie);
CREATE INDEX ON ${lod22_2d} (identificatie);

COMMIT;
