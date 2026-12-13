"""Databricks AI/BI (Lakeview) Dashboard builder and deployer."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.dashboards import Dashboard

from vgsales.config import PROJECT_ROOT, PipelineConfig, get_workspace_client, load_config
from vgsales.logging_config import get_logger

logger = get_logger("dashboard_manager")


def _counter_widget(
    name: str,
    title: str,
    dataset_name: str,
    field_name: str,
    display_name: str,
    x: int,
    y: int,
    width: int = 2,
    height: int = 3,
) -> dict[str, Any]:
    return {
        "widget": {
            "name": name,
            "queries": [
                {
                    "name": "main_query",
                    "query": {
                        "datasetName": dataset_name,
                        "fields": [{"name": field_name, "expression": f"`{field_name}`"}],
                        "disaggregated": True,
                    },
                }
            ],
            "spec": {
                "version": 2,
                "widgetType": "counter",
                "encodings": {
                    "value": {
                        "fieldName": field_name,
                        "displayName": display_name,
                    }
                },
                "frame": {"showTitle": True, "title": title},
            },
        },
        "position": {"x": x, "y": y, "width": width, "height": height},
    }


def _bar_widget(
    name: str,
    title: str,
    dataset_name: str,
    x_field: str,
    x_label: str,
    y_field: str,
    y_label: str,
    x: int,
    y: int,
    width: int = 3,
    height: int = 6,
    *,
    aggregate_sum: bool = False,
    color_field: str | None = None,
) -> dict[str, Any]:
    y_expr = f"SUM(`{y_field}`)" if aggregate_sum else f"`{y_field}`"
    y_query_field = f"sum_{y_field}" if aggregate_sum else y_field
    fields = [
        {"name": x_field, "expression": f"`{x_field}`"},
        {"name": y_query_field, "expression": y_expr},
    ]
    encodings: dict[str, Any] = {
        "x": {"fieldName": x_field, "scale": {"type": "categorical"}, "displayName": x_label},
        "y": {
            "fieldName": y_query_field,
            "scale": {"type": "quantitative"},
            "displayName": y_label,
        },
    }
    if color_field:
        fields.append({"name": color_field, "expression": f"`{color_field}`"})
        encodings["color"] = {
            "fieldName": color_field,
            "scale": {"type": "categorical"},
            "displayName": color_field.replace("_", " ").title(),
        }

    return {
        "widget": {
            "name": name,
            "queries": [
                {
                    "name": "main_query",
                    "query": {
                        "datasetName": dataset_name,
                        "fields": fields,
                        "disaggregated": not aggregate_sum,
                    },
                }
            ],
            "spec": {
                "version": 3,
                "widgetType": "bar",
                "encodings": encodings,
                "frame": {"showTitle": True, "title": title},
            },
        },
        "position": {"x": x, "y": y, "width": width, "height": height},
    }


def _line_widget(
    name: str,
    title: str,
    dataset_name: str,
    x_field: str,
    x_label: str,
    y_field: str,
    y_label: str,
    x: int,
    y: int,
    width: int = 6,
    height: int = 6,
    *,
    aggregate_sum: bool = False,
) -> dict[str, Any]:
    y_expr = f"SUM(`{y_field}`)" if aggregate_sum else f"`{y_field}`"
    y_query_field = f"sum_{y_field}" if aggregate_sum else y_field
    return {
        "widget": {
            "name": name,
            "queries": [
                {
                    "name": "main_query",
                    "query": {
                        "datasetName": dataset_name,
                        "fields": [
                            {"name": x_field, "expression": f"`{x_field}`"},
                            {"name": y_query_field, "expression": y_expr},
                        ],
                        "disaggregated": not aggregate_sum,
                    },
                }
            ],
            "spec": {
                "version": 3,
                "widgetType": "line",
                "encodings": {
                    "x": {
                        "fieldName": x_field,
                        "scale": {"type": "quantitative"},
                        "displayName": x_label,
                    },
                    "y": {
                        "fieldName": y_query_field,
                        "scale": {"type": "quantitative"},
                        "displayName": y_label,
                    },
                },
                "frame": {"showTitle": True, "title": title},
            },
        },
        "position": {"x": x, "y": y, "width": width, "height": height},
    }


def _pie_widget(
    name: str,
    title: str,
    dataset_name: str,
    label_field: str,
    label_display: str,
    value_field: str,
    value_display: str,
    x: int,
    y: int,
    width: int = 3,
    height: int = 6,
) -> dict[str, Any]:
    return {
        "widget": {
            "name": name,
            "queries": [
                {
                    "name": "main_query",
                    "query": {
                        "datasetName": dataset_name,
                        "fields": [
                            {"name": label_field, "expression": f"`{label_field}`"},
                            {"name": value_field, "expression": f"`{value_field}`"},
                        ],
                        "disaggregated": True,
                    },
                }
            ],
            "spec": {
                "version": 3,
                "widgetType": "pie",
                "encodings": {
                    "angle": {
                        "fieldName": value_field,
                        "scale": {"type": "quantitative"},
                        "displayName": value_display,
                    },
                    "color": {
                        "fieldName": label_field,
                        "scale": {"type": "categorical"},
                        "displayName": label_display,
                    },
                },
                "frame": {"showTitle": True, "title": title},
            },
        },
        "position": {"x": x, "y": y, "width": width, "height": height},
    }


def _heatmap_widget(
    name: str,
    title: str,
    dataset_name: str,
    x_field: str,
    x_label: str,
    y_field: str,
    y_label: str,
    value_field: str,
    value_label: str,
    x: int,
    y: int,
    width: int = 6,
    height: int = 7,
) -> dict[str, Any]:
    return {
        "widget": {
            "name": name,
            "queries": [
                {
                    "name": "main_query",
                    "query": {
                        "datasetName": dataset_name,
                        "fields": [
                            {"name": x_field, "expression": f"`{x_field}`"},
                            {"name": y_field, "expression": f"`{y_field}`"},
                            {"name": f"sum_{value_field}", "expression": f"SUM(`{value_field}`)"},
                        ],
                        "disaggregated": False,
                    },
                }
            ],
            "spec": {
                "version": 3,
                "widgetType": "heatmap",
                "encodings": {
                    "x": {
                        "fieldName": x_field,
                        "scale": {"type": "categorical"},
                        "displayName": x_label,
                    },
                    "y": {
                        "fieldName": y_field,
                        "scale": {"type": "categorical"},
                        "displayName": y_label,
                    },
                    "color": {
                        "fieldName": f"sum_{value_field}",
                        "scale": {"type": "quantitative"},
                        "displayName": value_label,
                    },
                },
                "frame": {"showTitle": True, "title": title},
            },
        },
        "position": {"x": x, "y": y, "width": width, "height": height},
    }


def _table_widget(
    name: str,
    title: str,
    dataset_name: str,
    columns: list[tuple[str, str]],
    x: int,
    y: int,
    width: int = 6,
    height: int = 7,
) -> dict[str, Any]:
    return {
        "widget": {
            "name": name,
            "queries": [
                {
                    "name": "main_query",
                    "query": {
                        "datasetName": dataset_name,
                        "fields": [{"name": col, "expression": f"`{col}`"} for col, _ in columns],
                        "disaggregated": True,
                    },
                }
            ],
            "spec": {
                "version": 1,
                "widgetType": "table",
                "encodings": {"columns": [{"fieldName": col, "displayName": label} for col, label in columns]},
                "frame": {"showTitle": True, "title": title},
            },
        },
        "position": {"x": x, "y": y, "width": width, "height": height},
    }


def _filter_widget(
    name: str,
    title: str,
    dataset_name: str,
    field_name: str,
    x: int,
    y: int,
    width: int = 3,
    height: int = 2,
) -> dict[str, Any]:
    query_name = f"filter_{name}"
    return {
        "widget": {
            "name": name,
            "queries": [
                {
                    "name": query_name,
                    "query": {
                        "datasetName": dataset_name,
                        "fields": [{"name": field_name, "expression": f"`{field_name}`"}],
                        "disaggregated": False,
                    },
                }
            ],
            "spec": {
                "version": 2,
                "widgetType": "filter-multi-select",
                "frame": {"showTitle": True, "title": title},
                "encodings": {
                    "fields": [
                        {
                            "fieldName": field_name,
                            "displayName": title,
                            "queryName": query_name,
                        }
                    ]
                },
            },
        },
        "position": {"x": x, "y": y, "width": width, "height": height},
    }


def _header_widget(
    name: str, lines: list[str], x: int = 0, y: int = 0, width: int = 6, height: int = 2
) -> dict[str, Any]:
    return {
        "widget": {
            "name": name,
            "multilineTextboxSpec": {"lines": lines},
        },
        "position": {"x": x, "y": y, "width": width, "height": height},
    }


def build_executive_overview_spec(config: PipelineConfig) -> dict[str, Any]:
    """Build Lakeview JSON specification for Dashboard 1: Executive Overview."""
    t_overview = config.gold_table("sales_overview")
    t_year = config.gold_table("sales_by_year")
    t_genre = config.gold_table("sales_by_genre")
    t_platform = config.gold_table("sales_by_platform")
    t_publisher = config.gold_table("sales_by_publisher")
    t_region = config.gold_table("sales_by_region")
    t_top_games = config.gold_table("top_games")

    datasets = [
        {
            "name": "ds_overview",
            "displayName": "Sales Overview KPIs",
            "query": (
                f"SELECT total_global_sales, total_game_releases, total_platforms, "
                f"total_publishers, total_genres, "
                "CONCAT(CAST(earliest_release_year AS STRING), ' - ', "
                "CAST(latest_release_year AS STRING)) AS year_span "
                f"FROM {t_overview}"
            ),
        },
        {
            "name": "ds_sales_by_year",
            "displayName": "Global Sales by Year",
            "query": (
                f"SELECT year, game_releases, global_sales, na_sales, eu_sales, jp_sales, other_sales "
                f"FROM {t_year} ORDER BY year"
            ),
        },
        {
            "name": "ds_sales_by_genre",
            "displayName": "Global Sales by Genre",
            "query": (
                f"SELECT genre, global_sales, game_releases, market_share_pct FROM {t_genre} ORDER BY global_sales DESC"
            ),
        },
        {
            "name": "ds_sales_by_platform",
            "displayName": "Top Platforms by Global Sales",
            "query": (
                f"SELECT platform, global_sales, game_releases, market_share_pct "
                f"FROM {t_platform} ORDER BY global_sales DESC LIMIT 15"
            ),
        },
        {
            "name": "ds_sales_by_region",
            "displayName": "Regional Sales Contribution",
            "query": (
                f"SELECT region, total_sales, share_of_regional_total_pct FROM {t_region} ORDER BY total_sales DESC"
            ),
        },
        {
            "name": "ds_top_10_games",
            "displayName": "Top 10 Games by Global Sales",
            "query": (
                f"SELECT name, platform, year, genre, publisher, global_sales "
                f"FROM {t_top_games} ORDER BY sales_rank ASC LIMIT 10"
            ),
        },
        {
            "name": "ds_top_10_publishers",
            "displayName": "Top 10 Publishers by Global Sales",
            "query": (
                f"SELECT publisher, global_sales, game_releases, market_share_pct "
                f"FROM {t_publisher} ORDER BY global_sales DESC LIMIT 10"
            ),
        },
    ]

    layout = [
        _header_widget(
            "exec_header",
            [
                "## Video Game Sales — Executive Overview",
                (
                    "Global video game sales performance across platforms, genres, "
                    "publishers, and regions (units in millions)."
                ),
            ],
            x=0,
            y=0,
            width=6,
            height=2,
        ),
        # KPI Row 1
        _counter_widget(
            "kpi_total_sales",
            "Total Global Sales (M)",
            "ds_overview",
            "total_global_sales",
            "Global Sales (M)",
            0,
            2,
            2,
            3,
        ),
        _counter_widget(
            "kpi_total_games",
            "Total Game Releases",
            "ds_overview",
            "total_game_releases",
            "Game Releases",
            2,
            2,
            2,
            3,
        ),
        _counter_widget(
            "kpi_total_platforms",
            "Total Platforms",
            "ds_overview",
            "total_platforms",
            "Platforms",
            4,
            2,
            2,
            3,
        ),
        # KPI Row 2
        _counter_widget(
            "kpi_total_publishers",
            "Total Publishers",
            "ds_overview",
            "total_publishers",
            "Publishers",
            0,
            5,
            2,
            3,
        ),
        _counter_widget(
            "kpi_total_genres",
            "Number of Genres",
            "ds_overview",
            "total_genres",
            "Genres",
            2,
            5,
            2,
            3,
        ),
        _counter_widget(
            "kpi_year_span",
            "Release Year Span",
            "ds_overview",
            "year_span",
            "Earliest - Latest Year",
            4,
            5,
            2,
            3,
        ),
        # Trend Chart
        _line_widget(
            "chart_sales_by_year",
            "Global Sales by Release Year (Millions)",
            "ds_sales_by_year",
            "year",
            "Release Year",
            "global_sales",
            "Global Sales (M)",
            0,
            8,
            6,
            6,
        ),
        # Genre & Platform
        _bar_widget(
            "chart_sales_by_genre",
            "Global Sales by Genre (Millions)",
            "ds_sales_by_genre",
            "genre",
            "Genre",
            "global_sales",
            "Global Sales (M)",
            0,
            14,
            3,
            6,
        ),
        _bar_widget(
            "chart_sales_by_platform",
            "Top 15 Platforms by Global Sales (Millions)",
            "ds_sales_by_platform",
            "platform",
            "Platform",
            "global_sales",
            "Global Sales (M)",
            3,
            14,
            3,
            6,
        ),
        # Regional Sales Bar + Pie
        _bar_widget(
            "chart_sales_by_region_bar",
            "Global Sales by Region (Millions)",
            "ds_sales_by_region",
            "region",
            "Region",
            "total_sales",
            "Total Sales (M)",
            0,
            20,
            3,
            6,
        ),
        _pie_widget(
            "chart_regional_share_pie",
            "Regional Sales Contribution (%)",
            "ds_sales_by_region",
            "region",
            "Region",
            "total_sales",
            "Total Sales (M)",
            3,
            20,
            3,
            6,
        ),
        # Top 10 Games & Top 10 Publishers
        _bar_widget(
            "chart_top_10_games",
            "Top 10 Games by Global Sales (Millions)",
            "ds_top_10_games",
            "name",
            "Game Title",
            "global_sales",
            "Global Sales (M)",
            0,
            26,
            3,
            7,
        ),
        _bar_widget(
            "chart_top_10_publishers",
            "Top 10 Publishers by Global Sales (Millions)",
            "ds_top_10_publishers",
            "publisher",
            "Publisher",
            "global_sales",
            "Global Sales (M)",
            3,
            26,
            3,
            7,
        ),
    ]

    return {
        "datasets": datasets,
        "pages": [
            {
                "name": "executive_overview",
                "displayName": "Executive Overview",
                "layout": layout,
            }
        ],
    }


def build_market_analysis_spec(config: PipelineConfig) -> dict[str, Any]:
    """Build Lakeview JSON specification for Dashboard 2: Market Analysis with interactive filters."""
    t_cube = config.gold_table("genre_platform_analysis")
    t_top_games = config.gold_table("top_games")
    t_region = config.gold_table("sales_by_region")

    datasets = [
        {
            "name": "ds_market_cube",
            "displayName": "Video Game Market Analytical Cube",
            "query": (
                f"SELECT CAST(year AS STRING) AS year_label, year, platform, genre, publisher, "
                f"game_releases, na_sales, eu_sales, jp_sales, other_sales, global_sales "
                f"FROM {t_cube} WHERE year IS NOT NULL"
            ),
        },
        {
            "name": "ds_top_games_detail",
            "displayName": "Top Performing Games",
            "query": (
                f"SELECT sales_rank, name, platform, year, genre, publisher, "
                f"na_sales, eu_sales, jp_sales, other_sales, global_sales "
                f"FROM {t_top_games} ORDER BY sales_rank ASC LIMIT 100"
            ),
        },
        {
            "name": "ds_regional_summary",
            "displayName": "Regional Market Comparison",
            "query": (
                f"SELECT region, total_sales, share_of_regional_total_pct FROM {t_region} ORDER BY total_sales DESC"
            ),
        },
    ]

    layout = [
        _header_widget(
            "market_header",
            [
                "## Video Game Market Analysis",
                (
                    "Interactive exploration of platform performance, genre trends, publisher "
                    "dominance, and regional markets. Use the filters below to slice all market visuals."
                ),
            ],
            x=0,
            y=0,
            width=6,
            height=2,
        ),
        # Interactive Filters (Year, Platform, Genre, Publisher)
        _filter_widget("filter_year", "Release Year", "ds_market_cube", "year_label", 0, 2, 3, 2),
        _filter_widget("filter_platform", "Platform", "ds_market_cube", "platform", 3, 2, 3, 2),
        _filter_widget("filter_genre", "Genre", "ds_market_cube", "genre", 0, 4, 3, 2),
        _filter_widget("filter_publisher", "Publisher", "ds_market_cube", "publisher", 3, 4, 3, 2),
        # Platform & Genre Comparison
        _bar_widget(
            "mkt_platform_perf",
            "Platform Performance Comparison (Global Sales M)",
            "ds_market_cube",
            "platform",
            "Platform",
            "global_sales",
            "Global Sales (M)",
            0,
            6,
            3,
            6,
            aggregate_sum=True,
        ),
        _bar_widget(
            "mkt_genre_perf",
            "Genre Performance Comparison (Global Sales M)",
            "ds_market_cube",
            "genre",
            "Genre",
            "global_sales",
            "Global Sales (M)",
            3,
            6,
            3,
            6,
            aggregate_sum=True,
        ),
        # Genre vs Platform Heatmap
        _heatmap_widget(
            "mkt_genre_platform_heatmap",
            "Genre vs. Platform Sales Heatmap (Global Sales M)",
            "ds_market_cube",
            "platform",
            "Platform",
            "genre",
            "Genre",
            "global_sales",
            "Global Sales (M)",
            0,
            12,
            6,
            7,
        ),
        # Annual Sales Trends & Number of Releases by Year
        _line_widget(
            "mkt_annual_sales",
            "Annual Global Sales Trend (Millions)",
            "ds_market_cube",
            "year",
            "Release Year",
            "global_sales",
            "Global Sales (M)",
            0,
            19,
            3,
            6,
            aggregate_sum=True,
        ),
        _bar_widget(
            "mkt_releases_by_year",
            "Number of Game Releases by Year",
            "ds_market_cube",
            "year_label",
            "Release Year",
            "game_releases",
            "Game Releases",
            3,
            19,
            3,
            6,
            aggregate_sum=True,
        ),
        # Publisher Performance & Regional Market Comparison
        _bar_widget(
            "mkt_publisher_perf",
            "North America vs. Global Sales by Publisher",
            "ds_market_cube",
            "publisher",
            "Publisher",
            "global_sales",
            "Global Sales (M)",
            0,
            25,
            3,
            6,
            aggregate_sum=True,
        ),
        _bar_widget(
            "mkt_regional_comp",
            "Regional Market Comparison (Total Sales M)",
            "ds_regional_summary",
            "region",
            "Region",
            "total_sales",
            "Total Sales (M)",
            3,
            25,
            3,
            6,
        ),
        # Top Performing Games Chart & Detailed Analytical Table
        _table_widget(
            "mkt_top_games_table",
            "Top Performing Games — Detailed Analytical Table",
            "ds_top_games_detail",
            [
                ("sales_rank", "Rank"),
                ("name", "Game Title"),
                ("platform", "Platform"),
                ("year", "Year"),
                ("genre", "Genre"),
                ("publisher", "Publisher"),
                ("na_sales", "NA Sales (M)"),
                ("eu_sales", "EU Sales (M)"),
                ("jp_sales", "JP Sales (M)"),
                ("other_sales", "Other Sales (M)"),
                ("global_sales", "Global Sales (M)"),
            ],
            0,
            31,
            6,
            8,
        ),
    ]

    return {
        "datasets": datasets,
        "pages": [
            {
                "name": "market_analysis",
                "displayName": "Market Analysis",
                "layout": layout,
            }
        ],
    }


def _upsert_and_publish_dashboard(
    client: WorkspaceClient,
    *,
    display_name: str,
    parent_path: str,
    warehouse_id: str,
    spec: dict[str, Any],
    artifact_path: Path,
) -> dict[str, Any]:
    """Save local .lvdash.json artifact and create/update + publish in Databricks."""
    artifact_path.parent.mkdir(parents=True, exist_ok=True)
    serialized = json.dumps(spec, indent=2)
    artifact_path.write_text(serialized, encoding="utf-8")
    logger.info("Saved dashboard artifact to '%s'.", artifact_path)

    existing_id: str | None = None
    for dash in client.lakeview.list():
        if dash.display_name == display_name:
            existing_id = dash.dashboard_id
            break

    if existing_id:
        dashboard = client.lakeview.update(
            dashboard_id=existing_id,
            dashboard=Dashboard(
                display_name=display_name,
                warehouse_id=warehouse_id,
                serialized_dashboard=serialized,
            ),
        )
        action = "updated"
    else:
        dashboard = client.lakeview.create(
            dashboard=Dashboard(
                display_name=display_name,
                parent_path=parent_path,
                warehouse_id=warehouse_id,
                serialized_dashboard=serialized,
            )
        )
        action = "created"

    dashboard_id = dashboard.dashboard_id
    published = False
    publish_error: str | None = None
    try:
        client.lakeview.publish(
            dashboard_id=dashboard_id,
            warehouse_id=warehouse_id,
            embed_credentials=True,
        )
        published = True
    except Exception as exc:  # noqa: BLE001
        publish_error = str(exc)
        logger.warning("Dashboard '%s' created/updated but publish returned: %s", display_name, exc)

    host = (client.config.host or "").rstrip("/")
    url = f"{host}/dashboardsv3/{dashboard_id}"
    published_url = f"{host}/dashboardsv3/{dashboard_id}/published" if published else None

    logger.info(
        "Dashboard '%s' %s successfully | id=%s | published=%s | url=%s",
        display_name,
        action,
        dashboard_id,
        published,
        url,
    )
    return {
        "display_name": display_name,
        "action": action,
        "dashboard_id": dashboard_id,
        "published": published,
        "publish_error": publish_error,
        "url": url,
        "published_url": published_url,
        "artifact_path": str(artifact_path),
    }


def deploy_dashboards(config: PipelineConfig | None = None) -> list[dict[str, Any]]:
    """Build, save, deploy, and publish both Video Game Sales AI/BI dashboards."""
    cfg = config or load_config()
    client = get_workspace_client(cfg)
    me = client.current_user.me()
    parent_path = f"/Workspace/Users/{me.user_name}/vgsales-dashboards"
    client.workspace.mkdirs(parent_path)

    exec_spec = build_executive_overview_spec(cfg)
    market_spec = build_market_analysis_spec(cfg)

    results = [
        _upsert_and_publish_dashboard(
            client,
            display_name="Video Game Sales — Executive Overview",
            parent_path=parent_path,
            warehouse_id=cfg.databricks.warehouse_id,
            spec=exec_spec,
            artifact_path=PROJECT_ROOT / "dashboards" / "executive_overview" / "executive_overview.lvdash.json",
        ),
        _upsert_and_publish_dashboard(
            client,
            display_name="Video Game Market Analysis",
            parent_path=parent_path,
            warehouse_id=cfg.databricks.warehouse_id,
            spec=market_spec,
            artifact_path=PROJECT_ROOT / "dashboards" / "market_analysis" / "market_analysis.lvdash.json",
        ),
    ]
    return results


def main() -> None:
    results = deploy_dashboards()
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
