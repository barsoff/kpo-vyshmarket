CREATE ROLE orders_app LOGIN PASSWORD 'orders_local';
CREATE ROLE payments_app LOGIN PASSWORD 'payments_local';

CREATE DATABASE orders OWNER orders_app;
CREATE DATABASE payments OWNER payments_app;
REVOKE ALL ON DATABASE orders, payments, postgres, template1 FROM PUBLIC;

\connect orders
SET ROLE orders_app;
\ir ../internal/orders/schema.sql

\connect payments
SET ROLE payments_app;
\ir ../internal/payments/schema.sql
