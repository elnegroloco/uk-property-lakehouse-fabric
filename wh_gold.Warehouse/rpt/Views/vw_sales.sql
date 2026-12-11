CREATE VIEW rpt.vw_sales AS
SELECT
    f.transaction_id,
    d.[date]             AS sale_date,
    d.year               AS sale_year,
    d.month_name         AS sale_month,
    d.year_month,
    p.property_type_desc AS property_type,
    p.tenure,
    p.is_new_build,
    l.postcode,
    l.postcode_area,
    l.town_city,
    l.district,
    l.county,
    f.price,
    f.is_standard_sale,
    f.is_price_outlier
FROM lh_gold.ppd.fact_sales   AS f
JOIN lh_gold.ppd.dim_date     AS d ON d.date_key     = f.date_key
JOIN lh_gold.ppd.dim_property AS p ON p.property_key = f.property_key
JOIN lh_gold.ppd.dim_location AS l ON l.location_key = f.location_key;

GO