--liquibase formatted sql

--changeset flinklab:002-seed-users
-- Sample data for the lab.
INSERT INTO users (full_name, email, phone) VALUES
    ('Aysel Məmmədova', 'aysel@example.az', '+994501112233'),
    ('Rauf Həsənov', 'rauf@example.az', '+994552223344'),
    ('Leyla Quliyeva', 'leyla@example.az', '+994703334455'),
    ('Elvin Əliyev', 'elvin@example.az', '+994774445566'),
    ('Nigar İsmayılova', 'nigar@example.az', '+994515556677');

--changeset flinklab:002-seed-orders
INSERT INTO orders (user_id, product, quantity, amount, currency, status)
SELECT u.id, o.product, o.quantity, o.amount, 'AZN', o.status
FROM (VALUES
    ('aysel@example.az', 'Laptop', 1, 2499.00, 'PAID'),
    ('aysel@example.az', 'Mouse', 2, 59.80, 'DELIVERED'),
    ('rauf@example.az', 'Phone', 1, 1899.99, 'NEW'),
    ('leyla@example.az', 'Monitor', 2, 1200.00, 'SHIPPED'),
    ('leyla@example.az', 'Keyboard', 1, 149.50, 'PAID'),
    ('leyla@example.az', 'Headphones', 1, 320.00, 'NEW'),
    ('elvin@example.az', 'Tablet', 1, 999.00, 'CANCELLED'),
    ('nigar@example.az', 'Printer', 1, 450.00, 'PAID')
) AS o (email, product, quantity, amount, status)
JOIN users u ON u.email = o.email;
