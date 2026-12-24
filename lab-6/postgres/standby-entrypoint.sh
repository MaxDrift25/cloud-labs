#!/bin/bash
set -e

mkdir -p "$PGDATA"
if [ ! -s "$PGDATA/PG_VERSION" ]; then
    until pg_isready -h primary -p 5432 -U postgres -d courier; do
        echo "Waiting for PostgreSQL primary..."
        sleep 2
    done
    rm -rf "$PGDATA"/*
    PGPASSWORD=replicator_password pg_basebackup -h primary -p 5432 -D "$PGDATA" -U replicator -Fp -Xs -P
    touch "$PGDATA/standby.signal"
    cat >> "$PGDATA/postgresql.auto.conf" <<'EOF'
primary_conninfo = 'host=primary port=5432 user=replicator password=replicator_password application_name=standby'
EOF
    chmod 700 "$PGDATA"
fi
exec postgres -c hot_standby=on -c listen_addresses='*' -c hba_file=/etc/postgresql/pg_hba.conf
