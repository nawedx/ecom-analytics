-- ClickHouse E-Commerce Analytics Schema
-- Optimized for real-time event processing at 5k+ events/sec

-- ============================================================================
-- 1. RAW EVENTS TABLE
-- ============================================================================
-- Main table to store all e-commerce events
-- Using MergeTree engine for high-performance inserts and queries
CREATE TABLE IF NOT EXISTS analytics.events
(
    event_time DateTime64(3) CODEC(Delta, ZSTD),
    event_date Date DEFAULT toDate(event_time),
    event_type LowCardinality(String),
    user_id UInt64 CODEC(Delta, ZSTD),
    session_id String CODEC(ZSTD),
    product_id UInt32 CODEC(Delta, ZSTD),
    product_name String CODEC(ZSTD),
    product_price Float32 CODEC(ZSTD),
    category LowCardinality(String),
    quantity UInt16 DEFAULT 1,
    revenue Float64 DEFAULT 0,

    -- Metadata
    created_at DateTime DEFAULT now()
)
ENGINE = MergeTree()
PARTITION BY toYYYYMMDD(event_date)
ORDER BY (event_type, event_time, user_id)
TTL event_date + INTERVAL 7 DAY
SETTINGS
    index_granularity = 8192,
    enable_mixed_granularity_parts = 1;

-- Add indexes for common query patterns
CREATE INDEX idx_user_id ON analytics.events (user_id) TYPE minmax GRANULARITY 4;
CREATE INDEX idx_product_id ON analytics.events (product_id) TYPE minmax GRANULARITY 4;
CREATE INDEX idx_session_id ON analytics.events (session_id) TYPE bloom_filter GRANULARITY 4;

-- ============================================================================
-- 2. PER-MINUTE AGGREGATED METRICS
-- ============================================================================
-- Destination table for per-minute aggregations
CREATE TABLE IF NOT EXISTS analytics.events_per_minute
(
    minute DateTime,
    event_type LowCardinality(String),
    event_count UInt64,
    unique_users UInt64,
    unique_sessions UInt64,
    total_revenue Float64,
    avg_price Float64,

    -- Metadata
    updated_at DateTime DEFAULT now()
)
ENGINE = SummingMergeTree()
PARTITION BY toYYYYMM(minute)
ORDER BY (minute, event_type)
TTL minute + INTERVAL 30 DAY
SETTINGS index_granularity = 8192;

-- Materialized view to populate per-minute aggregations in real-time
CREATE MATERIALIZED VIEW IF NOT EXISTS analytics.events_per_minute_mv
TO analytics.events_per_minute
AS
SELECT
    toStartOfMinute(event_time) as minute,
    event_type,
    count() as event_count,
    uniq(user_id) as unique_users,
    uniq(session_id) as unique_sessions,
    sum(revenue) as total_revenue,
    avg(product_price) as avg_price
FROM analytics.events
GROUP BY minute, event_type;

-- ============================================================================
-- 3. PRODUCT POPULARITY METRICS
-- ============================================================================
-- Destination table for product-level aggregations
CREATE TABLE IF NOT EXISTS analytics.product_metrics
(
    hour DateTime,
    product_id UInt32,
    product_name String,
    category LowCardinality(String),

    -- View metrics
    view_count UInt64,
    unique_viewers UInt64,

    -- Cart metrics
    add_to_cart_count UInt64,

    -- Purchase metrics
    purchase_count UInt64,
    total_quantity UInt64,
    total_revenue Float64,

    -- Conversion metrics
    view_to_cart_rate Float64,
    cart_to_purchase_rate Float64,

    -- Metadata
    updated_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(updated_at)
PARTITION BY toYYYYMM(hour)
ORDER BY (hour, product_id)
TTL hour + INTERVAL 90 DAY
SETTINGS index_granularity = 8192;

-- Materialized view to populate product metrics in real-time
CREATE MATERIALIZED VIEW IF NOT EXISTS analytics.product_metrics_mv
TO analytics.product_metrics
AS
SELECT
    toStartOfHour(event_time) as hour,
    product_id,
    any(product_name) as product_name,
    any(category) as category,

    -- View metrics
    countIf(event_type = 'product_view') as view_count,
    uniqIf(user_id, event_type = 'product_view') as unique_viewers,

    -- Cart metrics
    countIf(event_type = 'add_to_cart') as add_to_cart_count,

    -- Purchase metrics
    countIf(event_type = 'purchase') as purchase_count,
    sumIf(quantity, event_type = 'purchase') as total_quantity,
    sumIf(revenue, event_type = 'purchase') as total_revenue,

    -- Conversion rates
    if(view_count > 0, add_to_cart_count / view_count, 0) as view_to_cart_rate,
    if(add_to_cart_count > 0, purchase_count / add_to_cart_count, 0) as cart_to_purchase_rate

FROM analytics.events
WHERE product_id > 0
GROUP BY hour, product_id;

-- ============================================================================
-- 4. SESSION ANALYTICS
-- ============================================================================
-- Track user session behavior
CREATE TABLE IF NOT EXISTS analytics.session_metrics
(
    session_start DateTime,
    session_id String,
    user_id UInt64,

    -- Session activity
    event_count UInt32,
    session_duration_sec UInt32,
    pages_viewed UInt32,
    products_viewed UInt32,
    items_added_to_cart UInt32,
    purchased Bool,

    -- Revenue
    total_revenue Float64,

    -- Metadata
    last_event_time DateTime,
    created_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(last_event_time)
PARTITION BY toYYYYMM(session_start)
ORDER BY (session_start, session_id)
TTL session_start + INTERVAL 30 DAY
SETTINGS index_granularity = 8192;

-- ============================================================================
-- 5. REAL-TIME DASHBOARD VIEWS
-- ============================================================================

-- Last 5 minutes summary (for real-time dashboard)
CREATE VIEW IF NOT EXISTS analytics.realtime_summary AS
SELECT
    'last_5min' as time_window,
    count() as total_events,
    count() / 300 as events_per_second,
    uniq(user_id) as unique_users,
    uniq(session_id) as unique_sessions,
    countIf(event_type = 'page_view') as page_views,
    countIf(event_type = 'product_view') as product_views,
    countIf(event_type = 'add_to_cart') as add_to_carts,
    countIf(event_type = 'purchase') as purchases,
    sum(revenue) as total_revenue,
    avg(product_price) as avg_product_price,
    now() as query_time
FROM analytics.events
WHERE event_time >= now() - INTERVAL 5 MINUTE;

-- Top products in last hour
CREATE VIEW IF NOT EXISTS analytics.top_products_hourly AS
SELECT
    product_id,
    any(product_name) as product_name,
    any(category) as category,
    countIf(event_type = 'product_view') as views,
    countIf(event_type = 'add_to_cart') as cart_adds,
    countIf(event_type = 'purchase') as purchases,
    sumIf(revenue, event_type = 'purchase') as revenue,
    count() as total_events
FROM analytics.events
WHERE event_time >= now() - INTERVAL 1 HOUR
GROUP BY product_id
ORDER BY purchases DESC, revenue DESC
LIMIT 20;

-- Category performance
CREATE VIEW IF NOT EXISTS analytics.category_performance AS
SELECT
    category,
    count() as total_events,
    countIf(event_type = 'product_view') as views,
    countIf(event_type = 'add_to_cart') as cart_adds,
    countIf(event_type = 'purchase') as purchases,
    sum(revenue) as total_revenue,
    avg(product_price) as avg_price,
    uniq(user_id) as unique_users
FROM analytics.events
WHERE event_time >= now() - INTERVAL 1 HOUR
  AND category != ''
GROUP BY category
ORDER BY total_revenue DESC;

-- ============================================================================
-- 6. INITIALIZATION COMPLETE
-- ============================================================================
SELECT 'ClickHouse schema initialized successfully!' as status;
