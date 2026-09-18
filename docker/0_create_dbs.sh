#!/bin/bash
set -e

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    CREATE USER sl_user WITH PASSWORD 'sl_pass';
    CREATE DATABASE seoulbikepulse OWNER sl_user;
    CREATE DATABASE airflow_meta OWNER sl_user;
    GRANT ALL PRIVILEGES ON DATABASE seoulbikepulse TO sl_user;
    GRANT ALL PRIVILEGES ON DATABASE airflow_meta TO sl_user;
EOSQL

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname seoulbikepulse -f /opt/schema/init.sql
