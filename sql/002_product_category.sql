-- 002_product_category.sql: which category each known product belongs to. PostgreSQL 16. Re-runnable.
-- Apply from the repo root, after 001_schema.sql:
--   docker compose exec -T db psql -U kloudkart -d kloudkart -f - < sql/002_product_category.sql
-- derived from 4,648 clean rows; no catalogue supplied (Open question)
-- Clean rows: a four-digit product_id and a standard-spelling category. In them every product has exactly
-- one category. Evidence: evidence/findings/probe3e_category_20261216T160008Z.txt, sections 1 and 2.
-- A re-run adds missing products and leaves existing rows alone, so a later correction is not undone.

\set ON_ERROR_STOP on
BEGIN;

CREATE TABLE IF NOT EXISTS product_category (
    product_id text PRIMARY KEY,
    category   text NOT NULL
);

COMMENT ON TABLE product_category IS
    'derived from 4,648 clean rows; no catalogue supplied (Open question)';

INSERT INTO product_category (product_id, category) VALUES
    ('9001', 'Phones and Accessories'),
    ('9002', 'Phones and Accessories'),
    ('9003', 'Phones and Accessories'),
    ('9004', 'Phones and Accessories'),
    ('9005', 'Phones and Accessories'),
    ('9006', 'Phones and Accessories'),
    ('9007', 'Phones and Accessories'),
    ('9008', 'Phones and Accessories'),
    ('9009', 'Appliances'),
    ('9010', 'Appliances'),
    ('9011', 'Appliances'),
    ('9012', 'Appliances'),
    ('9013', 'Appliances'),
    ('9014', 'Appliances'),
    ('9015', 'Fashion'),
    ('9016', 'Fashion'),
    ('9017', 'Fashion'),
    ('9018', 'Fashion'),
    ('9019', 'Fashion'),
    ('9020', 'Fashion'),
    ('9021', 'Groceries'),
    ('9022', 'Groceries'),
    ('9023', 'Groceries'),
    ('9024', 'Groceries'),
    ('9025', 'Groceries'),
    ('9026', 'Groceries')
ON CONFLICT (product_id) DO NOTHING;

COMMIT;
