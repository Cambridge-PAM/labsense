from __future__ import annotations

import sys
from pathlib import Path
from typing import Any, Dict, Tuple

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from Labsense_SQL.Fumehood_dashboard import calculate_sash_percentage_open

DEFAULT_UREASIL_PATH = Path(
    r"C:\Labsense\Exported data\Case study ureasil\UreasilCaseStudy.xlsx"
)

_METRIC_DISPLAY_NAMES = {
    "sash": "Sash Opening (%)",
    "light": "Light (lux)",
    "power": "Power (kW)",
}

_METRIC_ORDER = ("sash", "light", "power")
_GROUP_ORDER = ("Bad", "Good")

_GROUP_COLUMN_OFFSETS = {
    "Bad": 0,
    "Good": 4,
}

_LIGHT_MATCH_WINDOWS = {
    "Bad": (
        pd.Timestamp("2025-02-24 15:20:00"),
        pd.Timestamp("2025-02-24 16:00:00"),
    ),
    "Good": (
        pd.Timestamp("2024-11-27 14:30:00"),
        pd.Timestamp("2024-11-27 14:40:00"),
    ),
}


def _build_metric_frame(
    raw_df: pd.DataFrame,
    timestamp_col: int,
    value_col: int,
    value_name: str,
) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "Timestamp": pd.to_datetime(
                raw_df.iloc[2:, timestamp_col], errors="coerce"
            ),
            value_name: pd.to_numeric(raw_df.iloc[2:, value_col], errors="coerce"),
        }
    ).dropna(subset=["Timestamp", value_name])


def _first_five_minute_average(series_df: pd.DataFrame, value_name: str) -> float:
    first_timestamp = series_df["Timestamp"].min()
    first_five_minutes = series_df.loc[
        series_df["Timestamp"] < first_timestamp + pd.Timedelta(minutes=5),
        value_name,
    ]
    return float(first_five_minutes.mean())


def _calculate_dashboard_sash_opening(
    distance_series: pd.Series,
    lab_id: int,
    sublab_id: int,
) -> pd.Series:
    return distance_series.apply(
        lambda distance: calculate_sash_percentage_open(
            float(distance),
            lab_id=lab_id,
            sublab_id=sublab_id,
        )
    )


def _scale_case_study_light(parsed_data: Dict[str, Dict[str, pd.DataFrame]]) -> float:
    bad_start, bad_end = _LIGHT_MATCH_WINDOWS["Bad"]
    good_start, good_end = _LIGHT_MATCH_WINDOWS["Good"]

    bad_light = parsed_data["Bad"]["light"]
    good_light = parsed_data["Good"]["light"]
    light_col = _METRIC_DISPLAY_NAMES["light"]

    bad_window = bad_light.loc[
        (bad_light["Timestamp"] >= bad_start) & (bad_light["Timestamp"] <= bad_end),
        light_col,
    ]
    good_window = good_light.loc[
        (good_light["Timestamp"] >= good_start) & (good_light["Timestamp"] <= good_end),
        light_col,
    ]

    if bad_window.empty or good_window.empty:
        raise ValueError(
            "Cannot scale light data because one of the requested time windows has no samples."
        )

    bad_mean = float(bad_window.mean())
    good_mean = float(good_window.mean())
    if bad_mean == 0:
        raise ValueError(
            "Cannot scale bad light data because the reference window average is zero."
        )

    scale_factor = good_mean / bad_mean
    parsed_data["Bad"]["light"] = bad_light.assign(
        **{light_col: bad_light[light_col] * scale_factor}
    )
    return scale_factor


def load_ureasil_case_study_data(
    workbook_path: str | Path = DEFAULT_UREASIL_PATH,
    lab_id: int = 1,
    sublab_id: int = 3,
) -> Dict[str, Dict[str, pd.DataFrame]]:
    """Load the Ureasil case study workbook into bad/good sensor series.

    The workbook stores two logical header rows:
    - row 1: group labels (`Bad`, `Good`)
    - row 2: one `Timestamp` column followed by `sash`, `light`, and `power`
      columns for each group

    Returns a nested mapping of group -> metric -> DataFrame where each DataFrame
    contains `Timestamp` plus a single value column.
    """

    workbook_path = Path(workbook_path)
    if not workbook_path.exists():
        raise FileNotFoundError(f"Workbook not found: {workbook_path}")

    raw_df = pd.read_excel(workbook_path, header=None)
    if raw_df.shape[0] < 3 or raw_df.shape[1] < 8:
        raise ValueError(
            "Unexpected workbook layout. Expected at least 3 rows and 8 columns."
        )

    parsed_data: Dict[str, Dict[str, pd.DataFrame]] = {}

    for group_name, start_col in _GROUP_COLUMN_OFFSETS.items():
        metric_frames: Dict[str, pd.DataFrame] = {}

        timestamp_col = start_col
        timestamp_name = str(raw_df.iat[1, timestamp_col]).strip().lower()
        if timestamp_name != "timestamp":
            raise ValueError(
                f"Unexpected timestamp column '{raw_df.iat[1, timestamp_col]}' "
                f"in {group_name} block."
            )

        for offset in range(1, 4):
            value_col = start_col + offset
            metric_name = str(raw_df.iat[1, value_col]).strip().lower()

            if metric_name not in _METRIC_DISPLAY_NAMES:
                raise ValueError(
                    f"Unexpected metric '{raw_df.iat[1, value_col]}' in {group_name} block."
                )

            value_name = _METRIC_DISPLAY_NAMES[metric_name]
            metric_df = _build_metric_frame(
                raw_df,
                timestamp_col,
                value_col,
                value_name,
            )

            metric_frames[metric_name] = metric_df

        parsed_data[group_name] = metric_frames

    good_closed_reference_mm = _first_five_minute_average(
        parsed_data["Good"]["sash"],
        "Sash Opening (%)",
    )
    bad_closed_reference_mm = _first_five_minute_average(
        parsed_data["Bad"]["sash"],
        "Sash Opening (%)",
    )
    bad_baseline_offset_mm = bad_closed_reference_mm - good_closed_reference_mm

    for group_name in _GROUP_ORDER:
        sash_df = parsed_data[group_name]["sash"].copy()

        if group_name == "Bad":
            sash_df["Sash Opening (%)"] = (
                sash_df["Sash Opening (%)"] - bad_baseline_offset_mm
            )

        sash_df["Sash Opening (%)"] = _calculate_dashboard_sash_opening(
            sash_df["Sash Opening (%)"],
            lab_id=lab_id,
            sublab_id=sublab_id,
        )
        parsed_data[group_name]["sash"] = sash_df.dropna(subset=["Sash Opening (%)"])

    _scale_case_study_light(parsed_data)

    # Convert per-minute energy style readings to average power in kW.
    for group_name in _GROUP_ORDER:
        power_col = _METRIC_DISPLAY_NAMES["power"]
        parsed_data[group_name]["power"][power_col] = (
            parsed_data[group_name]["power"][power_col] * 60.0
        )

    return parsed_data


def summarize_ureasil_case_study_data(
    parsed_data: Dict[str, Dict[str, pd.DataFrame]],
    light_threshold_lux: float = 100.0,
    sash_threshold_percent: float = 2.0,
) -> pd.DataFrame:
    """Summarize light-on time, sash opening, and energy for Bad/Good periods.

    Light-on duration is estimated by linear interpolation between adjacent
    readings. Power is trapezoidally integrated over each period's timestamps.
    """
    summaries = []
    for group_name in _GROUP_ORDER:
        light_df = (
            parsed_data[group_name]["light"]
            .sort_values("Timestamp")
            .drop_duplicates("Timestamp", keep="last")
        )
        light_col = _METRIC_DISPLAY_NAMES["light"]
        light_values = light_df[light_col].to_numpy(dtype=float)

        light_on_seconds = 0.0
        light_observed_seconds = 0.0
        for index in range(len(light_df) - 1):
            elapsed_seconds = (
                light_df["Timestamp"].iloc[index + 1]
                - light_df["Timestamp"].iloc[index]
            ).total_seconds()
            if elapsed_seconds <= 0:
                continue

            start_value = light_values[index]
            end_value = light_values[index + 1]
            light_observed_seconds += elapsed_seconds
            if start_value > light_threshold_lux and end_value > light_threshold_lux:
                light_on_seconds += elapsed_seconds
            elif (start_value > light_threshold_lux) != (
                end_value > light_threshold_lux
            ):
                crossing_fraction = (light_threshold_lux - start_value) / (
                    end_value - start_value
                )
                above_fraction = (
                    1.0 - crossing_fraction
                    if end_value > light_threshold_lux
                    else crossing_fraction
                )
                light_on_seconds += elapsed_seconds * above_fraction

        if light_observed_seconds == 0:
            raise ValueError(
                f"Cannot calculate light-on time for {group_name}: "
                "at least two distinct light timestamps are required."
            )

        sash_df = parsed_data[group_name]["sash"]
        sash_col = _METRIC_DISPLAY_NAMES["sash"]
        sash_values = sash_df.loc[sash_df[sash_col] > sash_threshold_percent, sash_col]
        if sash_values.empty:
            raise ValueError(
                f"Cannot calculate average sash opening for {group_name}: "
                f"no readings exceed {sash_threshold_percent}%."
            )

        power_df = (
            parsed_data[group_name]["power"]
            .sort_values("Timestamp")
            .drop_duplicates("Timestamp", keep="last")
        )
        power_col = _METRIC_DISPLAY_NAMES["power"]
        power_values = power_df[power_col].to_numpy(dtype=float)
        energy_kwh = 0.0
        period_seconds = 0.0
        for index in range(len(power_df) - 1):
            elapsed_hours = (
                power_df["Timestamp"].iloc[index + 1]
                - power_df["Timestamp"].iloc[index]
            ).total_seconds() / 3600.0
            if elapsed_hours <= 0:
                continue
            period_seconds += elapsed_hours * 3600.0
            energy_kwh += (
                (power_values[index] + power_values[index + 1]) / 2.0
            ) * elapsed_hours

        if period_seconds == 0:
            raise ValueError(
                f"Cannot calculate energy for {group_name}: "
                "at least two distinct power timestamps are required."
            )

        period_hours = period_seconds / 3600.0
        summaries.append(
            {
                "Practice": group_name,
                "Light > 100 lux (% of time)": (
                    light_on_seconds / light_observed_seconds * 100.0
                ),
                "Average sash opening > 2% (%)": float(sash_values.mean()),
                "Integrated energy (kWh)": energy_kwh,
                "Average energy (kWh/hour)": energy_kwh / period_hours,
                "Observed period (hours)": period_hours,
            }
        )

    return pd.DataFrame(summaries)


def plot_ureasil_case_study(
    workbook_path: str | Path = DEFAULT_UREASIL_PATH,
    output_path: str | Path | None = None,
    lab_id: int = 1,
    sublab_id: int = 3,
) -> Tuple[Any, Any, Dict[str, Dict[str, pd.DataFrame]]]:
    """Plot bad/good distance, light, and power data from the case study workbook.

    Returns `(fig, axes, parsed_data)` so the caller can further customize or inspect
    the plot. If `output_path` is provided, the figure is also saved there.
    """

    import matplotlib.pyplot as plt
    from matplotlib.lines import Line2D
    from matplotlib.ticker import FormatStrFormatter

    # Preserve editable text in exported PDF files.
    plt.rcParams["font.family"] = "Arial"
    plt.rcParams["pdf.fonttype"] = 42
    plt.rcParams["ps.fonttype"] = 42

    parsed_data = load_ureasil_case_study_data(
        workbook_path,
        lab_id=lab_id,
        sublab_id=sublab_id,
    )

    fig, base_axes = plt.subplots(nrows=2, ncols=1, figsize=(16, 14))
    fig.subplots_adjust(hspace=1.0)

    metric_colors = {
        "sash": "#1f77b4",
        "light": "#f39c12",
        "power": "#8e44ad",
    }
    title_fontsize = 39
    axis_label_fontsize = 33
    tick_fontsize = 33
    legend_fontsize = 33

    # Keep metric scales consistent between Bad and Good panels.
    metric_limits: Dict[str, Tuple[float, float]] = {}
    for metric_name in _METRIC_ORDER:
        value_name = _METRIC_DISPLAY_NAMES[metric_name]
        metric_values = pd.concat(
            [
                parsed_data[group_name][metric_name][value_name]
                for group_name in _GROUP_ORDER
            ],
            ignore_index=True,
        ).dropna()

        if metric_values.empty:
            metric_limits[metric_name] = (0.0, 1.0)
            continue

        min_value = float(metric_values.min())
        max_value = float(metric_values.max())
        span = max_value - min_value
        pad = span * 0.05 if span > 0 else max(abs(max_value) * 0.05, 1.0)
        metric_limits[metric_name] = (min_value - pad, max_value + pad)

    for col_index, group_name in enumerate(_GROUP_ORDER):
        group_data = parsed_data[group_name]
        group_start_timestamp = pd.concat(
            [group_data[metric_name]["Timestamp"] for metric_name in _METRIC_ORDER],
            ignore_index=True,
        ).min()
        sash_ax = base_axes[col_index]
        light_ax = sash_ax.twinx()
        power_ax = sash_ax.twinx()

        # Offset the third y-axis to the right so all three scales are readable.
        power_ax.spines["right"].set_position(("axes", 1.14))
        power_ax.spines["right"].set_visible(True)

        sash_ax.spines["left"].set_color(metric_colors["sash"])
        light_ax.spines["right"].set_color(metric_colors["light"])
        power_ax.spines["right"].set_color(metric_colors["power"])

        sash_df = group_data["sash"]
        light_df = group_data["light"]
        power_df = group_data["power"]

        sash_ax.plot(
            (sash_df["Timestamp"] - group_start_timestamp).dt.total_seconds() / 3600,
            sash_df[_METRIC_DISPLAY_NAMES["sash"]],
            color=metric_colors["sash"],
            linewidth=2.8,
        )
        light_ax.plot(
            (light_df["Timestamp"] - group_start_timestamp).dt.total_seconds() / 3600,
            light_df[_METRIC_DISPLAY_NAMES["light"]],
            color=metric_colors["light"],
            linewidth=2.6,
        )
        power_ax.plot(
            (power_df["Timestamp"] - group_start_timestamp).dt.total_seconds() / 3600,
            power_df[_METRIC_DISPLAY_NAMES["power"]],
            color=metric_colors["power"],
            linewidth=2.6,
        )

        sash_ax.set_title(f"{group_name} Practice", fontsize=title_fontsize, pad=56)
        sash_ax.set_xlabel("Duration (hours)", fontsize=axis_label_fontsize)
        sash_ax.set_ylabel(
            "Sash Opening (%)",
            color=metric_colors["sash"],
            fontsize=axis_label_fontsize,
        )
        light_ax.set_ylabel(
            "Light (lux)", color=metric_colors["light"], fontsize=axis_label_fontsize
        )
        power_ax.set_ylabel(
            "Power (kW)", color=metric_colors["power"], fontsize=axis_label_fontsize
        )

        sash_ax.tick_params(
            axis="y", colors=metric_colors["sash"], labelsize=tick_fontsize
        )
        light_ax.tick_params(
            axis="y", colors=metric_colors["light"], labelsize=tick_fontsize
        )
        power_ax.tick_params(
            axis="y", colors=metric_colors["power"], labelsize=tick_fontsize
        )
        sash_ax.tick_params(axis="x", labelsize=tick_fontsize)
        sash_ax.xaxis.set_major_formatter(FormatStrFormatter("%.2f"))

        sash_ax.set_ylim(*metric_limits["sash"])
        light_ax.set_ylim(*metric_limits["light"])
        power_ax.set_ylim(*metric_limits["power"])

        sash_ax.grid(True, alpha=0.3)

        legend_handles = [
            Line2D(
                [0], [0], color=metric_colors["sash"], lw=1.8, label="Sash Opening (%)"
            ),
            Line2D([0], [0], color=metric_colors["light"], lw=1.6, label="Light (lux)"),
            Line2D([0], [0], color=metric_colors["power"], lw=1.6, label="Power (kW)"),
        ]
        sash_ax.legend(
            handles=legend_handles,
            loc="lower center",
            bbox_to_anchor=(0.5, 1.0),
            borderaxespad=0.0,
            fontsize=legend_fontsize,
            ncol=3,
            frameon=False,
        )

    if output_path is not None:
        output_path = Path(output_path)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        png_path = (
            output_path.with_suffix(".png")
            if output_path.suffix
            else Path(f"{output_path}.png")
        )
        pdf_path = png_path.with_suffix(".pdf")
        fig.savefig(png_path, dpi=150, bbox_inches="tight")
        fig.savefig(pdf_path, bbox_inches="tight")

    return fig, base_axes, parsed_data


if __name__ == "__main__":
    output_file = Path("plots") / "ureasil_case_study.png"
    figure, _, parsed_data = plot_ureasil_case_study(output_path=output_file)
    summary = summarize_ureasil_case_study_data(parsed_data)
    print(f"Saved plot to {output_file.resolve()}")
    print(summary.to_string(index=False, float_format=lambda value: f"{value:.2f}"))
    figure.show()
