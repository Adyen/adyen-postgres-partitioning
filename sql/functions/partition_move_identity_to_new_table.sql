/*
        This function moves the identity columns from one table to another.

        CREATE TABLE ... (LIKE ... INCLUDING ALL) gives the new table its own identity sequence, which
        starts again at the first value. This function lets that sequence continue where the sequence of
        the template table is, and removes the identity from the template table.

        If a column of the new table is not an identity column yet, it becomes one with the sequence
        options (start, increment, minimum, maximum, cache, cycle) of the template table.
        The sequence keeps the name it has on the template table.

        If the sequence of the new table was already used or restarted, it keeps its name and is never set
        back. This is the mammoth of a table that was partitioned before this function existed.

        PARAMETER   TYPE    DESCRIPTION
        v_schema    TEXT    the schema the tables live in
        v_template  TEXT    the table to take the identity columns from
        v_new_table TEXT    the table to move the identity columns to

        Example: SELECT dba.partition_move_identity_to_new_table('public', 'orders_mammoth', 'orders');
*/
CREATE OR REPLACE FUNCTION dba.partition_move_identity_to_new_table(v_schema TEXT, v_template TEXT, v_new_table TEXT)
RETURNS BOOLEAN
LANGUAGE plpgsql
SET search_path = pg_catalog, dba, pg_temp
AS $func$
DECLARE
    v_template_name TEXT := format('%I.%I', LOWER(v_schema), LOWER(v_template));
    v_new_name      TEXT := format('%I.%I', LOWER(v_schema), LOWER(v_new_table));
    v_row           RECORD;
    v_new_seq       TEXT;
    v_from          RECORD;
    v_to            RECORD;
    v_is_new        BOOLEAN;
BEGIN
    FOR v_row IN
        SELECT a.attname, a.attidentity, c.relname AS seqname, s.*
        FROM pg_attribute a
        JOIN pg_depend d ON d.refclassid = 'pg_class'::regclass AND d.refobjid = a.attrelid
            AND d.refobjsubid = a.attnum AND d.classid = 'pg_class'::regclass AND d.deptype = 'i'
        JOIN pg_sequence s ON s.seqrelid = d.objid
        JOIN pg_class c ON c.oid = s.seqrelid
        WHERE a.attrelid = v_template_name::regclass
          AND a.attidentity <> ''
          AND NOT a.attisdropped
    LOOP
        IF EXISTS (SELECT 1 FROM pg_attribute
                   WHERE attrelid = v_new_name::regclass AND attname = v_row.attname AND attidentity = '') THEN
            EXECUTE format('ALTER TABLE %s ALTER COLUMN %I ADD GENERATED %s AS IDENTITY '
                           '(START WITH %s INCREMENT BY %s MINVALUE %s MAXVALUE %s CACHE %s %s)',
                v_new_name, v_row.attname,
                CASE v_row.attidentity WHEN 'a' THEN 'ALWAYS' ELSE 'BY DEFAULT' END,
                v_row.seqstart, v_row.seqincrement, v_row.seqmin, v_row.seqmax, v_row.seqcache,
                CASE WHEN v_row.seqcycle THEN 'CYCLE' ELSE 'NO CYCLE' END);
        END IF;

        SELECT d.objid::regclass::text INTO STRICT v_new_seq
        FROM pg_depend d
        JOIN pg_attribute a ON a.attrelid = d.refobjid AND a.attnum = d.refobjsubid
        WHERE d.refclassid = 'pg_class'::regclass AND d.refobjid = v_new_name::regclass
          AND a.attname = v_row.attname AND d.classid = 'pg_class'::regclass AND d.deptype = 'i';
        EXECUTE format('SELECT last_value, is_called FROM %s', v_row.seqrelid::regclass) INTO v_from;
        EXECUTE format('SELECT last_value, is_called FROM %s', v_new_seq) INTO v_to;

        v_is_new := NOT v_to.is_called AND v_to.last_value = v_row.seqstart;

        IF v_is_new
            OR (v_row.seqincrement > 0 AND v_from.last_value > v_to.last_value)
            OR (v_row.seqincrement < 0 AND v_from.last_value < v_to.last_value)
            OR (v_from.is_called AND v_from.last_value = v_to.last_value) THEN
            PERFORM setval(v_new_seq, v_from.last_value, v_from.is_called);
        END IF;

        EXECUTE format('ALTER TABLE %s ALTER COLUMN %I DROP IDENTITY', v_template_name, v_row.attname);

        IF v_is_new THEN
            EXECUTE format('ALTER SEQUENCE %s RENAME TO %I', v_new_seq, v_row.seqname);
        END IF;
    END LOOP;

    RETURN TRUE;
END
$func$;
