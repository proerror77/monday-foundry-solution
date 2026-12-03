#!/bin/sh
# First start only. Two application roles: an administrator that owns the schema and runs only in the
# one-shot bootstrap, and a runtime that owns nothing and cannot bypass row-level security.
set -eu
admin=$(cat /run/secrets/monday_admin_password)
runtime=$(cat /run/secrets/monday_runtime_password)
psql -v ON_ERROR_STOP=1 -U postgres -v admin="$admin" -v runtime="$runtime" <<'SQL'
CREATE ROLE monday_admin LOGIN BYPASSRLS PASSWORD :'admin';
CREATE ROLE monday_runtime LOGIN NOBYPASSRLS PASSWORD :'runtime';
CREATE DATABASE monday OWNER monday_admin;
REVOKE ALL ON DATABASE monday FROM PUBLIC;
GRANT CONNECT ON DATABASE monday TO monday_runtime;
\connect monday
CREATE EXTENSION btree_gist;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
SQL
