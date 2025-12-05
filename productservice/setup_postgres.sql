-- PostgreSQL Database Setup Script
-- Run this in your PostgreSQL client (pgAdmin, psql, etc.)

-- Create the database (if not exists)
CREATE DATABASE productservice;

-- Connect to the database
\c productservice;

-- Create the products table
CREATE TABLE products (
    id SERIAL PRIMARY KEY,
    name VARCHAR(200) NOT NULL,
    description TEXT,
    price NUMERIC(10, 2) NOT NULL,
    sku VARCHAR(100) UNIQUE
);

-- Create index on id (optional, since PRIMARY KEY already creates an index)
CREATE INDEX idx_products_id ON products (id);

-- Grant privileges (adjust username as needed)
-- GRANT ALL PRIVILEGES ON DATABASE productservice TO postgres;
-- GRANT ALL PRIVILEGES ON TABLE products TO postgres;
