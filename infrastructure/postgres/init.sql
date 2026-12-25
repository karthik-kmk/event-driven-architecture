CREATE USER orders_user WITH PASSWORD 'orders_password';
CREATE USER payments_user WITH PASSWORD 'payments_password';
CREATE USER inventory_user WITH PASSWORD 'inventory_password';

CREATE DATABASE orders_db OWNER orders_user;
CREATE DATABASE payments_db OWNER payments_user;
CREATE DATABASE inventory_db OWNER inventory_user;

REVOKE CONNECT ON DATABASE orders_db FROM PUBLIC;
REVOKE CONNECT ON DATABASE payments_db FROM PUBLIC;
REVOKE CONNECT ON DATABASE inventory_db FROM PUBLIC;

GRANT CONNECT ON DATABASE orders_db TO orders_user;
GRANT CONNECT ON DATABASE payments_db TO payments_user;
GRANT CONNECT ON DATABASE inventory_db TO inventory_user;