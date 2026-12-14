SET 'execution.checkpointing.interval' = '10 s';
SET 'execution.checkpointing.storage' = 'filesystem';
SET 'execution.checkpointing.dir' = 'file:///opt/flink/state/checkpoints';
SET 'execution.checkpointing.externalized-checkpoint-retention' = 'RETAIN_ON_CANCELLATION';
-- 1. 来源表：把 Kafka 中的 JSON 事件解释为列
CREATE TABLE kafka_order_events (
  event_id STRING,
  order_id STRING,
  order_item_id INT,
  order_status STRING,
  order_purchase_timestamp STRING,
    price STRING,
  freight_value STRING,
  proc_time AS PROCTIME()
) WITH (
  'connector' = 'kafka',
  'topic' = 'order_events',
  'properties.bootstrap.servers' = 'kafka:19092',
  'properties.group.id' = 'flink-order-events-demo',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);

-- 2. 输出表：按订单状态保存最新的汇总值
CREATE TABLE kafka_order_status_metrics (
  order_status STRING,
  item_rows BIGINT,
  item_price_total DECIMAL(38, 2),
  PRIMARY KEY (order_status) NOT ENFORCED
) WITH (
  'connector' = 'upsert-kafka',
  'topic' = 'order-status-metrics',
  'properties.bootstrap.servers' = 'kafka:19092',
  'key.format' = 'json',
  'value.format' = 'json',
  'value.fields-include' = 'EXCEPT_KEY'
);

-- 3. 持续计算：每来一条事件，就更新对应状态的汇总
INSERT INTO kafka_order_status_metrics
SELECT
  order_status,
  COUNT(*) AS item_rows,
  SUM(CAST(price AS DECIMAL(18, 2))) AS item_price_total
FROM (
  SELECT
    event_id,
    order_status,
    price,
    ROW_NUMBER() OVER (
      PARTITION BY event_id
      ORDER BY proc_time ASC
    ) AS row_num
  FROM kafka_order_events
) AS numbered
WHERE row_num = 1
GROUP BY order_status;