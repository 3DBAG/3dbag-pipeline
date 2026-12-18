/* WARNING: geoserver does not understand postgres arrays */
CREATE TABLE ${new_table} AS
WITH validate_compressed_files_cast AS (SELECT tile_id::text
                                             , CASE
                                                   WHEN cj_zip_ok ISNULL OR length(cj_zip_ok) = 0
                                                       THEN NULL::boolean
                                                   ELSE cj_zip_ok::boolean END                     AS cj_zip_ok
                                             , CASE
                                                   WHEN cj_file_ok ISNULL OR length(cj_file_ok) = 0
                                                       THEN NULL::boolean
                                                   ELSE cj_file_ok::boolean END                     AS cj_file_ok
                                             , CASE
                                                   WHEN cj_nr_building ISNULL OR length(cj_nr_building) = 0
                                                       THEN NULL::int
                                                   ELSE cj_nr_building::int END                    AS cj_nr_building
                                             , CASE
                                                   WHEN cj_nr_buildingpart ISNULL OR
                                                        length(cj_nr_buildingpart) = 0
                                                       THEN NULL::int
                                                   ELSE cj_nr_buildingpart::int END                AS cj_nr_buildingpart
                                             , CASE
                                                   WHEN cj_nr_invalid_building ISNULL OR
                                                        length(cj_nr_invalid_building) =
                                                        0 THEN NULL::int
                                                   ELSE cj_nr_invalid_building::int END            AS cj_nr_invalid_building
                                             , CASE
                                                   WHEN
                                                       cj_nr_invalid_buildingpart_lod12 ISNULL OR
                                                       length(cj_nr_invalid_buildingpart_lod12) =
                                                       0 THEN NULL::int
                                                   ELSE cj_nr_invalid_buildingpart_lod12::int END  AS cj_nr_invalid_buildingpart_lod12
                                             , CASE
                                                   WHEN
                                                       cj_nr_invalid_buildingpart_lod13 ISNULL OR
                                                       length(cj_nr_invalid_buildingpart_lod13) =
                                                       0 THEN NULL::int
                                                   ELSE cj_nr_invalid_buildingpart_lod13::int END  AS cj_nr_invalid_buildingpart_lod13
                                             , CASE
                                                   WHEN
                                                       cj_nr_invalid_buildingpart_lod22 ISNULL OR
                                                       length(cj_nr_invalid_buildingpart_lod22) =
                                                       0 THEN NULL::int
                                                   ELSE cj_nr_invalid_buildingpart_lod22::int END  AS cj_nr_invalid_buildingpart_lod22
                                             , CASE
                                                   WHEN cj_errors_lod12 ISNULL OR
                                                        length(cj_errors_lod12) = 0
                                                       THEN NULL::jsonb
                                                   ELSE cj_errors_lod12::jsonb END             AS cj_errors_lod12
                                             , CASE
                                                   WHEN cj_errors_lod13 ISNULL OR
                                                        length(cj_errors_lod13) = 0
                                                       THEN NULL::jsonb
                                                   ELSE cj_errors_lod13::jsonb END             AS cj_errors_lod13
                                             , CASE
                                                   WHEN cj_errors_lod22 ISNULL OR
                                                        length(cj_errors_lod22) = 0
                                                       THEN NULL::jsonb
                                                   ELSE cj_errors_lod22::jsonb END             AS cj_errors_lod22
                                             , CASE
                                                   WHEN
                                                       cj_nr_mismatch_errors_lod12 ISNULL OR
                                                       length(cj_nr_mismatch_errors_lod12) =
                                                       0 THEN NULL::int
                                                   ELSE cj_nr_mismatch_errors_lod12::int END       AS cj_nr_mismatch_errors_lod12
                                             , CASE
                                                   WHEN
                                                       cj_nr_mismatch_errors_lod13 ISNULL OR
                                                       length(cj_nr_mismatch_errors_lod13) =
                                                       0 THEN NULL::int
                                                   ELSE cj_nr_mismatch_errors_lod13::int END       AS cj_nr_mismatch_errors_lod13
                                             , CASE
                                                   WHEN
                                                       cj_nr_mismatch_errors_lod22 ISNULL OR
                                                       length(cj_nr_mismatch_errors_lod22) =
                                                       0 THEN NULL::int
                                                   ELSE cj_nr_mismatch_errors_lod22::int END       AS cj_nr_mismatch_errors_lod22
                                             , CASE
                                                   WHEN cj_schema_valid ISNULL OR
                                                        length(cj_schema_valid) = 0
                                                       THEN NULL::boolean
                                                   ELSE cj_schema_valid::boolean END               AS cj_schema_valid
                                             , CASE
                                                   WHEN cj_schema_warnings ISNULL OR
                                                        length(cj_schema_warnings) = 0
                                                       THEN NULL::boolean
                                                   ELSE cj_schema_warnings::boolean END            AS cj_schema_warnings
                                             , CASE
                                                   WHEN cj_attributes_with_errors ISNULL OR
                                                         length(cj_attributes_with_errors) = 0
                                                         THEN NULL::jsonb
                                                   ELSE cj_attributes_with_errors::jsonb END  AS cj_attributes_with_errors
                                             , CASE
                                                   WHEN cj_lod ISNULL OR length(cj_lod) = 0
                                                       THEN NULL::jsonb
                                                   ELSE cj_lod::jsonb END                      AS cj_lod
                                             , cj_download::text
                                             , cj_sha256::text
                                             , CASE
                                                   WHEN obj_zip_ok ISNULL OR length(obj_zip_ok) = 0
                                                       THEN NULL::boolean
                                                   ELSE obj_zip_ok::boolean END                    AS obj_zip_ok
                                             , CASE
                                                   WHEN obj_file_ok ISNULL OR
                                                        length(obj_file_ok) = 0
                                                       THEN NULL::boolean
                                                   ELSE obj_file_ok::boolean END               AS obj_file_ok
                                             , CASE
                                                   WHEN obj_nr_building ISNULL OR
                                                        length(obj_nr_building) = 0
                                                       THEN NULL::int
                                                   ELSE obj_nr_building::int END                   AS obj_nr_building
                                             , CASE
                                                   WHEN obj_nr_buildingpart ISNULL OR
                                                        length(obj_nr_buildingpart) = 0
                                                       THEN NULL::int
                                                   ELSE obj_nr_buildingpart::int END               AS obj_nr_buildingpart
                                             , CASE
                                                   WHEN
                                                       obj_nr_invalid_building ISNULL OR
                                                       length(obj_nr_invalid_building) =
                                                       0 THEN NULL::int
                                                   ELSE obj_nr_invalid_building::int END           AS obj_nr_invalid_building
                                             , CASE
                                                   WHEN
                                                       obj_nr_invalid_buildingpart_lod12 ISNULL OR
                                                       length(obj_nr_invalid_buildingpart_lod12) =
                                                       0 THEN NULL::int
                                                   ELSE obj_nr_invalid_buildingpart_lod12::int END AS obj_nr_invalid_buildingpart_lod12
                                             , CASE
                                                   WHEN
                                                       obj_nr_invalid_buildingpart_lod13 ISNULL OR
                                                       length(obj_nr_invalid_buildingpart_lod13) =
                                                       0 THEN NULL::int
                                                   ELSE obj_nr_invalid_buildingpart_lod13::int END AS obj_nr_invalid_buildingpart_lod13
                                             , CASE
                                                   WHEN
                                                       obj_nr_invalid_buildingpart_lod22 ISNULL OR
                                                       length(obj_nr_invalid_buildingpart_lod22) =
                                                       0 THEN NULL::int
                                                   ELSE obj_nr_invalid_buildingpart_lod22::int END AS obj_nr_invalid_buildingpart_lod22
                                             , CASE
                                                   WHEN obj_errors_lod12 ISNULL OR
                                                        length(obj_errors_lod12) = 0
                                                       THEN NULL::jsonb
                                                   ELSE obj_errors_lod12::jsonb END           AS obj_errors_lod12
                                             , CASE
                                                   WHEN obj_errors_lod13 ISNULL OR
                                                        length(obj_errors_lod13) = 0
                                                       THEN NULL::jsonb
                                                   ELSE obj_errors_lod13::jsonb END           AS obj_errors_lod13
                                             , CASE
                                                   WHEN obj_errors_lod22 ISNULL OR
                                                        length(obj_errors_lod22) = 0
                                                       THEN NULL::jsonb
                                                   ELSE obj_errors_lod22::jsonb END           AS obj_errors_lod22
                                             , obj_download::text
                                             , obj_sha256::text
                                             , CASE
                                                   WHEN gpkg_zip_ok ISNULL OR length(gpkg_zip_ok) = 0
                                                       THEN NULL::boolean
                                                   ELSE gpkg_zip_ok::boolean END                   AS gpkg_zip_ok
                                             , CASE
                                                   WHEN gpkg_file_ok ISNULL OR length(gpkg_file_ok) = 0
                                                       THEN NULL::boolean
                                                   ELSE gpkg_file_ok::boolean END                  AS gpkg_file_ok
                                             , CASE
                                                   WHEN gpkg_nr_building ISNULL OR
                                                        length(gpkg_nr_building) = 0
                                                       THEN NULL::int
                                                   ELSE gpkg_nr_building::int END                  AS gpkg_nr_building
                                             , CASE
                                                   WHEN gpkg_nr_buildingpart ISNULL OR
                                                        length(gpkg_nr_buildingpart) = 0
                                                       THEN NULL::int
                                                   ELSE gpkg_nr_buildingpart::int END              AS gpkg_nr_buildingpart
                                             , CASE
                                                   WHEN gpkg_nr_invalid_2d_geom ISNULL OR
                                                        length(gpkg_nr_invalid_2d_geom) = 0
                                                       THEN NULL::int
                                                   ELSE gpkg_nr_invalid_2d_geom::int END           AS gpkg_nr_invalid_2d_geom
                                             , CASE
                                                   WHEN gpkg_schema_valid ISNULL OR length(gpkg_schema_valid) = 0
                                                       THEN NULL::boolean
                                                   ELSE gpkg_schema_valid::boolean END            AS gpkg_schema_valid
                                             , CASE
                                                   WHEN gpkg_values_valid ISNULL OR length(gpkg_values_valid) = 0
                                                       THEN NULL::boolean
                                                   ELSE gpkg_values_valid::boolean END            AS gpkg_values_valid
                                             , CASE
                                                   WHEN gpkg_geometry_valid ISNULL OR length(gpkg_geometry_valid) = 0
                                                       THEN NULL::boolean
                                                   ELSE gpkg_geometry_valid::boolean END          AS gpkg_geometry_valid
                                            , CASE
                                                   WHEN gpkg_value_errors ISNULL OR
                                                         length(gpkg_value_errors) = 0
                                                         THEN NULL::jsonb
                                                   ELSE gpkg_value_errors::jsonb END AS gpkg_value_errors
                                            , CASE
                                                   WHEN gpkg_attributes_with_errors ISNULL OR
                                                         length(gpkg_attributes_with_errors) = 0
                                                         THEN NULL::jsonb
                                                   ELSE gpkg_attributes_with_errors::jsonb END AS gpkg_attributes_with_errors
                                             , gpkg_download::text
                                             , gpkg_sha256::text
                                             , CASE
                                                   WHEN ifc_zip_ok ISNULL OR length(ifc_zip_ok) = 0
                                                       THEN NULL::boolean
                                                   ELSE ifc_zip_ok::boolean END                   AS ifc_zip_ok
                                             , CASE
                                                   WHEN ifc_nr_ifc_files ISNULL OR
                                                        length(ifc_nr_ifc_files) = 0
                                                       THEN NULL::int
                                                   ELSE ifc_nr_ifc_files::int END                AS ifc_nr_ifc_files
                                             , CASE
                                                   WHEN ifc_nr_building ISNULL OR
                                                        length(ifc_nr_building) = 0
                                                       THEN NULL::int
                                                   ELSE ifc_nr_building::int END                 AS ifc_nr_building
                                             , CASE
                                                   WHEN ifc_nr_buildingpart ISNULL OR
                                                        length(ifc_nr_buildingpart) = 0
                                                       THEN NULL::int
                                                   ELSE ifc_nr_buildingpart::int END             AS ifc_nr_buildingpart
                                             , CASE
                                                   WHEN ifc_attributes_with_errors ISNULL OR
                                                         length(ifc_attributes_with_errors) = 0
                                                         THEN NULL::jsonb
                                                   ELSE ifc_attributes_with_errors::jsonb END  AS ifc_attributes_with_errors
                                             , ifc_download::text
                                             , ifc_sha256::text
                                        FROM ${validate_compressed_files})
SELECT af.*, ti.wkt AS geometry
FROM ${export_index} ti
         JOIN validate_compressed_files_cast af USING (tile_id);
