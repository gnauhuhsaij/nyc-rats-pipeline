USE ROLE ACCOUNTADMIN;
USE WAREHOUSE NYCRATS_WH;

CREATE DATABASE IF NOT EXISTS NYC_RATS;
USE DATABASE NYC_RATS;

CREATE SCHEMA IF NOT EXISTS RAW;
CREATE SCHEMA IF NOT EXISTS STAGING;
CREATE SCHEMA IF NOT EXISTS INTERMEDIATE;
CREATE SCHEMA IF NOT EXISTS MARTS;
USE SCHEMA RAW;

CREATE TABLE IF NOT EXISTS RAW.RAT_COMPLAINTS_311 (
    unique_key VARCHAR PRIMARY KEY,
    created_date VARCHAR,
    closed_date VARCHAR,
    complaint_type VARCHAR,
    descriptor VARCHAR,
    incident_zip VARCHAR,
    borough VARCHAR,
    latitude VARCHAR,
    longitude VARCHAR,
    status VARCHAR,
    _loaded_at TIMESTAMP_NTZ
);

CREATE TABLE IF NOT EXISTS RAW.RODENT_INSPECTIONS (
    job_id VARCHAR,
    inspection_date VARCHAR,
    inspection_type VARCHAR,
    result VARCHAR,
    zip_code VARCHAR,
    borough VARCHAR,
    nta VARCHAR,
    latitude VARCHAR,
    longitude VARCHAR,
    _loaded_at TIMESTAMP_NTZ
);

CREATE TABLE IF NOT EXISTS RAW.WEATHER_DAILY (
    weather_date VARCHAR,
    temperature_2m_mean VARCHAR,
    temperature_2m_max VARCHAR,
    temperature_2m_min VARCHAR,
    precipitation_sum VARCHAR,
    _loaded_at TIMESTAMP_NTZ
);
