-- Identical (homogeneous) schema on all three nodes.
CREATE TABLE IF NOT EXISTS trips (
  trip_id         BIGINT        NOT NULL PRIMARY KEY,
  pickup_datetime DATETIME      NOT NULL,          -- fragmentation key (month)
  pu_location_id  INT           NOT NULL,
  trip_distance   DECIMAL(8,2)  NOT NULL,
  fare_amount     DECIMAL(8,2)  NOT NULL,
  payment_type    TINYINT       NOT NULL,
  -- replication metadata: (version, origin_node) orders conflicting writes (last-writer-wins)
  version         INT           NOT NULL DEFAULT 1,
  origin_node     TINYINT       NOT NULL DEFAULT 1,
  is_deleted      TINYINT       NOT NULL DEFAULT 0,   -- tombstone so deletes replicate/recover too
  updated_at      TIMESTAMP(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
  INDEX idx_pickup (pickup_datetime),
  INDEX idx_updated (updated_at)
) ENGINE=InnoDB;

-- Transactional outbox: replication work not yet acknowledged by a target node.
CREATE TABLE IF NOT EXISTS outbox (
  id         BIGINT AUTO_INCREMENT PRIMARY KEY,
  target     TINYINT NOT NULL,
  trip_id    BIGINT  NOT NULL,
  payload    JSON    NOT NULL,
  attempts   INT     NOT NULL DEFAULT 0,
  last_error VARCHAR(200) NULL,
  created_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  INDEX idx_target (target, id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS event_log (
  id     BIGINT AUTO_INCREMENT PRIMARY KEY,
  ts     TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  event  VARCHAR(40)  NOT NULL,
  detail VARCHAR(500) NULL
) ENGINE=InnoDB;
