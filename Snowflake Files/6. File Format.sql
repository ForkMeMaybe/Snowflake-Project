use schema common;
-- create file formats csv (India), json (France), Parquet (USA)
create or replace file format my_csv_format
  type = csv
  field_delimiter = ','
  skip_header = 1
  null_if = ('null', 'null')
  empty_field_as_null = true
  field_optionally_enclosed_by = '\042'
  compression = auto;

CREATE OR REPLACE FILE FORMAT my_csvv_format -- to load foreign exchange data
TYPE = 'CSV'
FIELD_DELIMITER = ','
SKIP_HEADER = 1
DATE_FORMAT = 'DD-MM-YYYY';

-- json file format with strip outer array true
create or replace file format my_json_format
  type = json
  strip_outer_array = true
  compression = auto;

-- parquet file format
create or replace file format my_parquet_format
  type = parquet
  compression = snappy;

show file formats;