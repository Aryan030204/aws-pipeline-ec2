-- =============================================================================
-- Add `state` to the four city-wise tables and make it part of the primary key.
--
--   daily_city_sessions_summary_shopify    (date, city, state)
--   hourly_city_sessions_summary_shopify   (date, hour, city, state)
--   daily_citywise_summary                 (date, city, state)
--   hourly_citywise_summary                (date, hour, city, state)
--
-- Existing rows get state = 'Unknown'. The same city name exists in several
-- states, which is why state is part of the key.
--
-- RUN BEFORE DEPLOYING the code that writes `state`. The previous code keeps
-- working against the new schema (it lists its columns; state takes the
-- default). The new code skips city writes, with an error in the log, on a
-- database where this has not been run.
--
-- Changing a primary key REBUILDS the table: run off-peak, one brand database
-- at a time. Idempotent - safe to run more than once. A table that does not
-- exist yet is skipped (the pipeline creates it with `state` already).
--     mysql -h <host> -u <user> -p<pwd> <brand_db> < 010_add_state_to_city_tables.sql
--
-- Verify after:  SHOW CREATE TABLE daily_citywise_summary;
-- =============================================================================

DROP PROCEDURE IF EXISTS _add_city_state_010;

DELIMITER $$

CREATE PROCEDURE _add_city_state_010(IN tbl VARCHAR(64), IN key_cols VARCHAR(200))
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.TABLES
        WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = tbl
    ) THEN
        SELECT CONCAT('  = ', tbl, ' does not exist yet, skipped') AS log;
    ELSEIF EXISTS (
        SELECT 1 FROM information_schema.COLUMNS
        WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = tbl AND COLUMN_NAME = 'state'
    ) THEN
        SELECT CONCAT('  = ', tbl, '.state already present') AS log;
    ELSE
        SET @s = CONCAT(
            'ALTER TABLE `', tbl, '` ',
            'ADD COLUMN `state` VARCHAR(100) NOT NULL DEFAULT ''Unknown'' AFTER `city`, ',
            'DROP PRIMARY KEY, ',
            'ADD PRIMARY KEY (', key_cols, ')'
        );
        PREPARE stmt FROM @s; EXECUTE stmt; DEALLOCATE PREPARE stmt;
        SELECT CONCAT('  + added ', tbl, '.state') AS log;
    END IF;
END$$

DELIMITER ;

CALL _add_city_state_010('daily_city_sessions_summary_shopify', '`date`, `city`, `state`');
CALL _add_city_state_010('hourly_city_sessions_summary_shopify', '`date`, `hour`, `city`, `state`');
CALL _add_city_state_010('daily_citywise_summary', '`date`, `city`, `state`');
CALL _add_city_state_010('hourly_citywise_summary', '`date`, `hour`, `city`, `state`');

DROP PROCEDURE IF EXISTS _add_city_state_010;

SELECT '=== 010_add_state_to_city_tables COMPLETE ===' AS section;
