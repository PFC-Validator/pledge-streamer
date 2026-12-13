-- Run once as the database owner on an AGE-enabled PostgreSQL 18 server.
CREATE EXTENSION IF NOT EXISTS age;
LOAD 'age';
SET search_path = ag_catalog, public;
SELECT create_graph('pledge');
SELECT create_vlabel('pledge','Account');
SELECT create_vlabel('pledge','Tx');
SELECT create_elabel('pledge','TRANSFERRED');
SELECT create_elabel('pledge','ADDRESSES');
CREATE UNIQUE INDEX pledge_account_id ON pledge."Account" (agtype_access_operator(VARIADIC ARRAY[properties, '"id"'::agtype]));
CREATE UNIQUE INDEX pledge_tx_id ON pledge."Tx" (agtype_access_operator(VARIADIC ARRAY[properties, '"id"'::agtype]));
CREATE INDEX pledge_transfer_sender ON pledge."TRANSFERRED" (start_id);
CREATE INDEX pledge_transfer_recipient ON pledge."TRANSFERRED" (end_id);
CREATE INDEX pledge_addresses_tx ON pledge."ADDRESSES" (start_id);
