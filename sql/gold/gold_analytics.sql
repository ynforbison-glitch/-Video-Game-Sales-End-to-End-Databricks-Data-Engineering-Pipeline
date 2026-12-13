-- Gold Layer Analytical SQL Queries

-- 1. Executive KPIs
SELECT * FROM workspace.vgsales.gold_sales_overview;

-- 2. Top 10 Platforms by Global Sales
SELECT platform, game_releases, global_sales, market_share_pct
FROM workspace.vgsales.gold_sales_by_platform
ORDER BY global_sales DESC
LIMIT 10;

-- 3. Genre Performance
SELECT genre, game_releases, global_sales, avg_sales_per_game, market_share_pct
FROM workspace.vgsales.gold_sales_by_genre
ORDER BY global_sales DESC;

-- 4. Top 10 Publishers
SELECT publisher, game_releases, platforms_supported, global_sales, market_share_pct
FROM workspace.vgsales.gold_sales_by_publisher
ORDER BY global_sales DESC
LIMIT 10;

-- 5. Regional Market Share
SELECT region, total_sales, share_of_regional_total_pct
FROM workspace.vgsales.gold_sales_by_region
ORDER BY total_sales DESC;

-- 6. Top 10 Games Worldwide
SELECT sales_rank, name, platform, year, genre, publisher, global_sales
FROM workspace.vgsales.gold_top_games
ORDER BY sales_rank ASC
LIMIT 10;
