-- Mengaktifkan ekstensi PostGIS untuk analisis geospasial (titik jemput/antar taksi)
CREATE EXTENSION IF NOT EXISTS postgis;

-- Membuat schema arsitektur Medallion / Data Warehouse
CREATE SCHEMA IF NOT EXISTS staging;    -- Tempat mendarat data mentah
CREATE SCHEMA IF NOT EXISTS core;       -- Tempat Fact & Dimension Tables
CREATE SCHEMA IF NOT EXISTS marts;      -- Tempat tabel agregasi untuk Dashboard