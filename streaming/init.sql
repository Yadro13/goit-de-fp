USE olympic_dataset;

CREATE TABLE athlete_bio (
    athlete_id BIGINT NOT NULL PRIMARY KEY,
    name VARCHAR(128) NOT NULL,
    sex VARCHAR(16) NOT NULL,
    born VARCHAR(128) NOT NULL,
    height VARCHAR(32) NOT NULL,
    weight VARCHAR(32) NOT NULL,
    country VARCHAR(128) NOT NULL,
    country_noc CHAR(3) NOT NULL,
    description TEXT NOT NULL,
    special_notes TEXT NOT NULL
) DEFAULT CHARSET utf8mb4 COLLATE utf8mb4_0900_as_cs;

CREATE TABLE athlete_event_results (
    edition VARCHAR(64) NOT NULL,
    edition_id BIGINT NOT NULL,
    country_noc CHAR(3) NOT NULL,
    sport VARCHAR(64) NOT NULL,
    event VARCHAR(255) NOT NULL,
    result_id BIGINT NOT NULL,
    athlete VARCHAR(128) NOT NULL,
    athlete_id BIGINT NOT NULL,
    pos VARCHAR(32) NOT NULL,
    medal VARCHAR(16) NULL,
    isTeamSport VARCHAR(8) NOT NULL,
    INDEX (athlete_id)
) DEFAULT CHARSET utf8mb4 COLLATE utf8mb4_0900_as_cs;

LOAD DATA INFILE '/var/lib/mysql-files/athlete_bio.csv'
INTO TABLE athlete_bio
CHARACTER SET utf8mb4
FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY '"'
LINES TERMINATED BY '\r\n'
IGNORE 1 LINES;

LOAD DATA INFILE '/var/lib/mysql-files/athlete_event_results.csv'
INTO TABLE athlete_event_results
CHARACTER SET utf8mb4
FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' ESCAPED BY '"'
LINES TERMINATED BY '\n'
IGNORE 1 LINES
(edition, edition_id, country_noc, sport, event, result_id, athlete, athlete_id, pos, @medal, isTeamSport)
SET medal = NULLIF(@medal, '');

CREATE TABLE streaming_avg_stats (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
    update_id CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL UNIQUE,
    checkpoint_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    sport VARCHAR(64) NOT NULL,
    medal VARCHAR(16) NOT NULL,
    sex VARCHAR(16) NOT NULL,
    country_noc CHAR(3) NOT NULL,
    avg_height DOUBLE NOT NULL,
    avg_weight DOUBLE NOT NULL,
    event_count BIGINT NOT NULL,
    timestamp DATETIME(3) NOT NULL,
    batch_id BIGINT NOT NULL,
    INDEX (checkpoint_id, batch_id)
) DEFAULT CHARSET utf8mb4 COLLATE utf8mb4_0900_as_cs;
