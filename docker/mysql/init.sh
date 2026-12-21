#!/bin/bash
set -e

mysql -uroot -p"${MYSQL_ROOT_PASSWORD}" <<-EOSQL
    CREATE DATABASE IF NOT EXISTS ingest_db CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
    CREATE DATABASE IF NOT EXISTS fraud_db CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
    CREATE DATABASE IF NOT EXISTS ledger_db CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

    GRANT ALL PRIVILEGES ON ingest_db.* TO '${MYSQL_USER}'@'%';
    GRANT ALL PRIVILEGES ON fraud_db.* TO '${MYSQL_USER}'@'%';
    GRANT ALL PRIVILEGES ON ledger_db.* TO '${MYSQL_USER}'@'%';
    FLUSH PRIVILEGES;
EOSQL
