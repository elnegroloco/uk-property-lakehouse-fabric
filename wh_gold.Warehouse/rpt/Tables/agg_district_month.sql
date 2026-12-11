CREATE TABLE [rpt].[agg_district_month] (
    [year_month]    VARCHAR (MAX) NULL,
    [sale_year]     INT           NULL,
    [county]        VARCHAR (MAX) NULL,
    [district]      VARCHAR (MAX) NULL,
    [property_type] VARCHAR (MAX) NULL,
    [sales]         INT           NULL,
    [avg_price]     BIGINT        NULL,
    [min_price]     BIGINT        NULL,
    [max_price]     BIGINT        NULL
);


GO