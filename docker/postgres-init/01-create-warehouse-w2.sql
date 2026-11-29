-- Runs once, on the first start of an empty Postgres volume.
-- Database for the second warehouse (WarehouseService profile w2). The 'warehouse' schema and
-- tables inside it are created by the WarehouseService (Liquibase) on its first start.
CREATE DATABASE warehouse_w2;
