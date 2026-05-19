#!/bin/bash
set -e

echo "Initializing database..."


psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "market_data" <<-EOSQL
    SELECT 1;
EOSQL

echo "Database initialization complete"
