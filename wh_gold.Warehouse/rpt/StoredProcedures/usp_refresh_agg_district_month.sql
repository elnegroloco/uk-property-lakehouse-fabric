CREATE PROCEDURE rpt.usp_refresh_agg_district_month
AS
BEGIN
    BEGIN TRANSACTION;

    DELETE FROM rpt.agg_district_month;

    INSERT INTO rpt.agg_district_month
        (year_month, sale_year, county, district, property_type,
         sales, avg_price, min_price, max_price)
    SELECT
        year_month,
        sale_year,
        county,
        district,
        property_type,
        COUNT(*),
        CAST(ROUND(AVG(CAST(price AS FLOAT)), 0) AS BIGINT),
        MIN(price),
        MAX(price)
    FROM rpt.vw_sales
    WHERE is_standard_sale = 1
      AND is_price_outlier = 0
    GROUP BY year_month, sale_year, county, district, property_type;

    COMMIT TRANSACTION;
END;

GO