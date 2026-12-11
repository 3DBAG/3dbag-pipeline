COPY (
    SELECT *
    FROM floors_estimation.building_features_all
    WHERE construction_year > 1005
      AND construction_year < 2025
      AND h_roof_max < 300
      AND h_roof_70p IS NOT NULL
    ORDER BY identificatie
) TO STDOUT WITH (FORMAT CSV, HEADER);
