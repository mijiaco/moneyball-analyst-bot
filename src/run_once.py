"""One poll cycle and outbound REST posts (no gateway). For scheduled runners."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import sys
import time
from datetime import datetime
from typing import Any
from pathlib import Path
from zoneinfo import ZoneInfo

import certifi
import httpx
from dotenv import load_dotenv

from src.mfl_client import (
    MflClient,
    accounting_balance_by_franchise,
    draft_picks_by_franchise,
    franchise_names_from_league,
    player_points_by_id,
    player_salaries_by_franchise,
)
from src.mfl_env import (
    missing_mfl_connect_env_names,
    mfl_connect_env_help_suffix,
    mfl_connect_settings,
)
from src.google_sheets import fetch_top32_player_ids, sync_rfa_sheet
from src.rfa_report import (
    INVALID_RFA_CLAIM_COLOR,
    INVALID_RFA_CLAIM_TITLE,
    RFA_REPORT_COLOR,
    RFA_REPORT_TITLE,
    format_invalid_rfa_claim_text,
    format_rfa_report_text,
    invalid_claim_fingerprint,
    load_rfa_state,
    parse_bbid_waiver_claims,
    parse_free_agent_moves,
    save_rfa_state,
    update_rfa_state,
)
from src.roster_violations import (
    ACTIVE_ROSTER_CAN_BE_DEMOTED_COLOR,
    ACTIVE_ROSTER_CAN_BE_DEMOTED_TITLE,
    ROSTER_VIOLATIONS_COLOR,
    ROSTER_VIOLATIONS_TITLE,
    find_active_roster_ir_suspended,
    find_ir_eligibility_violations,
    find_salary_cap_violations,
    find_slot_limit_violations,
    find_starter_requirement_violations,
    format_active_roster_can_be_demoted_report_text,
    format_roster_violations_report_text,
    franchise_salaries_from_standings,
    franchise_salary_caps_from_league,
    injury_status_by_player_id,
    ir_eligible_statuses_from_env,
    league_slot_limits,
    starter_lineup_size,
    starter_position_minimums,
)
from src.top_scorers_report import (
    TOP_SCORERS_COLOR,
    due_top_scorer_slate_ids,
    format_top_scorers_report_text,
    nfl_week_from_schedule,
    parse_live_scoring_points,
    parse_nfl_schedule_games,
    player_scores_ready_for_slate,
    week_scores_from_exports,
    scores_for_slate,
    scoring_week_key,
    should_build_slate_report,
    top_scorers_by_position,
    top_scorers_dedupe_key,
    top_scorers_title,
    unposted_due_top_scorer_slate_ids,
)
from src.taxi_cut_report import (
    TAXI_CUT_ALERT_COLOR,
    TAXI_CUT_ALERT_TITLE,
    TAXI_CUT_WEEKLY_COLOR,
    TAXI_CUT_WEEKLY_TITLE,
    format_taxi_cut_alert_text,
    format_taxi_cut_weekly_report_text,
    group_taxi_cuts_for_alerts,
    include_taxi_salary_percent,
    load_taxi_cut_state,
    non_taxi_roster_players_from_rosters,
    parse_dropped_adjustment_details,
    parse_salary_adjustments,
    save_taxi_cut_state,
    taxi_cut_alert_fingerprint,
    taxi_players_from_rosters,
    unreimbursed_taxi_cuts,
    update_taxi_cut_state,
    parse_taxi_squad_moves,
)
from src.trade_notify import (
    cap_space_available_by_franchise,
    current_season_lookback_days,
    env_bool,
    format_draft_picks_report_text,
    format_roster_breakdown_report_text,
    format_traded_future_picks_with_accounting_report_text,
    format_top_traders_text,
    load_seen,
    roster_slot_counts_by_franchise,
    save_seen,
    top_trader_counts,
    traded_own_future_pick_rounds_by_franchise,
)
from src.draft_notify import selected_draft_picks_from_results
from src.top_rookie_report import (
    TOP_ROOKIE_BY_ROUND_COLOR,
    TOP_ROOKIE_BY_ROUND_TITLE,
    format_top_rookie_by_round_text,
    last_completed_nfl_week,
    top_rookie_dedupe_key,
    top_rookies_by_round,
)
from src.positional_average_report import (
    POSITIONAL_AVERAGES_COLOR,
    bye_adjustments_for_franchises,
    format_positional_averages_text,
    positional_averages_dedupe_key,
    positional_averages_for_playing_teams,
    positional_averages_title,
    team_position_scores_from_exports,
    week_scores_by_franchise,
)
from src.bowl_bracket_report import (
    BOWL_BRACKET_COLOR,
    BOWL_BRACKET_TITLE,
    LEAGUE_TEAM_COUNT,
    bowl_bracket_dedupe_key,
    format_bowl_bracket_text,
)
from src.playoff_picture_report import (
    FIRST_ROUND_BYE_COUNT,
    PLAYOFF_PICTURE_COLOR,
    PLAYOFF_PICTURE_TITLE,
    format_playoff_picture_text,
    playoff_picture_dedupe_key,
    playoff_teams_from_exports,
    seed_playoff_picture,
)
from src.points_leaderboard_report import (
    LOTTERY_BALLS_COLOR,
    LOTTERY_BALLS_TITLE,
    POINTS_LEADERBOARD_COLOR,
    POINTS_LEADERBOARD_TITLE,
    format_lottery_balls_report_text,
    format_points_leaderboard_text,
    lottery_ball_standings,
    lottery_balls_dedupe_key,
    points_leaderboard_dedupe_key,
    rank_standings_best_to_worst,
    standings_from_export,
)
from src.trade_poll_core import TradeMessagePayload, poll_trades_for_new_messages
from src.weekly_claim import claim_weekly_reports_week, weekly_report_dedupe_key

logger = logging.getLogger(__name__)

DISCORD_API = "https://discord.com/api/v10"


async def _post_embed_return_ok(
    client: httpx.AsyncClient,
    channel_id: str,
    payload,
) -> bool:
    body = {
        "embeds": [
            {
                "title": payload.title,
                "description": payload.description,
                "color": payload.color,
            }
        ]
    }
    url = f"{DISCORD_API}/channels/{channel_id}/messages"
    response = await client.post(url, json=body)
    if response.status_code == 429:
        try:
            retry_after = float(response.json().get("retry_after", 2))
        except (json.JSONDecodeError, TypeError, ValueError):
            retry_after = 2.0
        await asyncio.sleep(retry_after)
        response = await client.post(url, json=body)
    try:
        response.raise_for_status()
    except httpx.HTTPStatusError:
        logger.exception("Discord API error: %s %s", response.status_code, response.text)
        return False
    return True


def _weekly_reports_state_path(data_dir: Path) -> Path:
    return data_dir / "reports_state.json"


def _read_reports_state_json(state_path: Path) -> dict[str, Any]:
    if not state_path.is_file():
        return {}
    try:
        raw = json.loads(state_path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        return {}
    return raw if isinstance(raw, dict) else {}


def _write_reports_state_json(state_path: Path, data: dict[str, Any]) -> None:
    state_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = state_path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, sort_keys=True), encoding="utf-8")
    os.replace(tmp, state_path)


def _load_last_weekly_reports_week_key(state_path: Path) -> str:
    payload = _read_reports_state_json(state_path)
    week_key = payload.get("last_weekly_reports_week_key")
    return str(week_key).strip() if week_key is not None else ""


def _save_last_weekly_reports_week_key(state_path: Path, week_key: str) -> None:
    data = _read_reports_state_json(state_path)
    data["last_weekly_reports_week_key"] = week_key
    _write_reports_state_json(state_path, data)


def _current_week_key_et(now_et: datetime) -> str:
    iso_year, iso_week, _ = now_et.isocalendar()
    return f"{iso_year}-W{iso_week:02d}"


def _is_weekly_reports_due(now_et: datetime) -> bool:
    # Saturday at/after 3:00 PM Eastern Time
    return now_et.weekday() == 5 and now_et.hour >= 15


# 12:05 AM Central = 1:05 AM Eastern (CT stays one hour behind ET).
_POINTS_LEADERBOARD_DUE_ET = (1, 5)


def _is_points_leaderboard_due(now_et: datetime) -> bool:
    """Tuesday at/after 12:05 AM Central."""
    return now_et.weekday() == 1 and (now_et.hour, now_et.minute) >= (
        _POINTS_LEADERBOARD_DUE_ET
    )


# 9:00 AM Central = 10:00 AM Eastern (CT stays one hour behind ET).
_PLAYOFF_PICTURE_DUE_ET = (10, 0)


def _is_playoff_picture_due(now_et: datetime) -> bool:
    """Tuesday at/after 9:00 AM Central."""
    return now_et.weekday() == 1 and (now_et.hour, now_et.minute) >= (
        _PLAYOFF_PICTURE_DUE_ET
    )


# weekday(): Mon=0 ... Sun=6
_ROSTER_VIOLATIONS_SLOTS_BY_WEEKDAY: dict[int, tuple[tuple[int, int], ...]] = {
    0: ((19, 30),),  # Monday 7:30 PM ET
    1: ((15, 0),),  # Tuesday 3:00 PM ET
    2: ((15, 0),),  # Wednesday 3:00 PM ET
    3: ((19, 30),),  # Thursday 7:30 PM ET
    4: ((15, 0),),  # Friday 3:00 PM ET
    5: ((15, 0), (21, 0)),  # Saturday 3:00 PM ET and 9:00 PM ET (8:00 PM CT)
    6: ((10, 0), (12, 15), (15, 30), (19, 30)),  # Sunday 10:00 AM ET (9:00 AM CT), then 12:15 / 3:30 / 7:30 PM ET
}


def _roster_violations_slot_key(date_et: str, hour: int, minute: int) -> str:
    return f"{date_et}|{hour:02d}:{minute:02d}"


def _open_roster_violations_slot_keys(now_et: datetime) -> list[str]:
    """Return today's slot keys whose ET time has already been reached."""
    slots = _ROSTER_VIOLATIONS_SLOTS_BY_WEEKDAY.get(now_et.weekday(), ())
    if not slots:
        return []
    today = now_et.date().isoformat()
    now_hm = (now_et.hour, now_et.minute)
    return [
        _roster_violations_slot_key(today, hour, minute)
        for hour, minute in slots
        if now_hm >= (hour, minute)
    ]


def _posted_roster_violations_slots(state: dict[str, Any]) -> set[str]:
    raw = state.get("last_roster_violations_slots")
    if isinstance(raw, list):
        return {str(item) for item in raw if str(item).strip()}
    legacy = str(state.get("last_roster_violations_date_et") or "").strip()
    if legacy:
        # Migrate one-per-day cursor into a synthetic slot so we do not double-post
        # the same calendar day after upgrading to multi-slot Sundays.
        return {f"{legacy}|15:00"}
    return set()


def _is_sunday_unpaid_report_due(now_et: datetime) -> bool:
    # Sunday at/after 1:00 PM Eastern Time
    return now_et.weekday() == 6 and now_et.hour >= 13


def _is_sunday_active_roster_demote_report_due(now_et: datetime) -> bool:
    # Sunday at/after 11:00 AM Eastern Time
    return now_et.weekday() == 6 and now_et.hour >= 11


def _as_of_label_et(now_et: datetime) -> str:
    return now_et.strftime("%Y-%m-%d %I:%M %p ET")


def _chunk_text_by_sections(text: str, max_len: int = 3900) -> list[str]:
    sections = text.split("\n\n")
    chunks: list[str] = []
    current = ""
    for section in sections:
        candidate = section if not current else f"{current}\n\n{section}"
        if len(candidate) <= max_len:
            current = candidate
            continue
        if current:
            chunks.append(current)
        if len(section) <= max_len:
            current = section
            continue
        lines = section.splitlines()
        line_chunk = ""
        for line in lines:
            line_candidate = line if not line_chunk else f"{line_chunk}\n{line}"
            if len(line_candidate) <= max_len:
                line_chunk = line_candidate
            else:
                if line_chunk:
                    chunks.append(line_chunk)
                line_chunk = line
        current = line_chunk
    if current:
        chunks.append(current)
    return chunks


async def _async_main() -> int:
    load_dotenv()
    token = os.environ.get("DISCORD_BOT_TOKEN")
    channel_id = os.environ.get("DISCORD_CHANNEL_ID")
    if not token or not channel_id:
        if os.environ.get("GITHUB_ACTIONS") == "true":
            logger.error(
                "DISCORD_BOT_TOKEN and/or DISCORD_CHANNEL_ID are empty. "
                "Add them as repository secrets: Settings → Secrets and variables → Actions "
                "(names DISCORD_BOT_TOKEN and DISCORD_CHANNEL_ID must match exactly)."
            )
        else:
            logger.error("DISCORD_BOT_TOKEN and DISCORD_CHANNEL_ID are required (e.g. in .env)")
        return 1

    data_dir = Path(__file__).resolve().parent.parent / "data"
    seen_path = data_dir / "seen_trades.json"
    players_cache = data_dir / "players_cache.json"
    reports_state_path = _weekly_reports_state_path(data_dir)
    rfa_state_path = data_dir / "rfa_state.json"
    taxi_cut_state_path = data_dir / "taxi_cut_state.json"
    seen = load_seen(seen_path)

    lookback = int(os.environ.get("MFL_TRADE_LOOKBACK_DAYS", "14"))
    _max_age_raw = (os.environ.get("MFL_ANNOUNCE_MAX_AGE_HOURS") or "").strip()
    announce_max_age = float(_max_age_raw) if _max_age_raw else 48.0
    announce_pending = env_bool("MFL_ANNOUNCE_PENDING_TRADES", True)
    notify_once_per_trade = env_bool("MFL_NOTIFY_ONCE_PER_TRADE", True)
    announce_trade_bait = env_bool("MFL_ANNOUNCE_TRADE_BAIT", True)
    announce_draft_picks = env_bool("MFL_ANNOUNCE_DRAFT_PICKS", True)
    weekly_reports_enabled = env_bool("MFL_WEEKLY_REPORTS_ENABLED", True)
    weekly_reports_include_top_traders = env_bool(
        "MFL_WEEKLY_REPORTS_INCLUDE_TOP_TRADERS", False
    )
    weekly_reports_include_draft_picks = env_bool(
        "MFL_WEEKLY_REPORTS_INCLUDE_DRAFT_PICKS", True
    )
    weekly_reports_include_roster_breakdown = env_bool(
        "MFL_WEEKLY_REPORTS_INCLUDE_ROSTER_BREAKDOWN", True
    )
    daily_roster_violations_enabled = env_bool(
        "MFL_DAILY_ROSTER_VIOLATIONS_ENABLED",
        env_bool("MFL_WEEKLY_REPORTS_INCLUDE_ROSTER_VIOLATIONS", True),
    )
    weekly_reports_include_taxi_cut_refunds = env_bool(
        "MFL_WEEKLY_REPORTS_INCLUDE_TAXI_CUT_REFUNDS", True
    )
    sunday_unpaid_report_enabled = env_bool("MFL_SUNDAY_UNPAID_REPORT_ENABLED", True)
    sunday_active_roster_demote_report_enabled = env_bool(
        "MFL_SUNDAY_ACTIVE_ROSTER_DEMOTE_REPORT_ENABLED", False
    )
    top_scorers_report_enabled = env_bool("MFL_TOP_SCORERS_REPORT_ENABLED", True)
    points_leaderboard_report_enabled = env_bool(
        "MFL_POINTS_LEADERBOARD_REPORT_ENABLED", True
    )
    top_rookie_report_enabled = env_bool(
        "MFL_TOP_ROOKIE_BY_ROUND_REPORT_ENABLED", True
    )
    playoff_picture_report_enabled = env_bool(
        "MFL_PLAYOFF_PICTURE_REPORT_ENABLED", True
    )
    bowl_bracket_report_enabled = env_bool(
        "MFL_BOWL_BRACKET_REPORT_ENABLED", True
    )
    positional_averages_report_enabled = env_bool(
        "MFL_POSITIONAL_AVERAGES_REPORT_ENABLED", True
    )
    rfa_report_enabled = env_bool("MFL_RFA_REPORT_ENABLED", True)
    rfa_invalid_claim_alerts_enabled = env_bool(
        "MFL_RFA_INVALID_CLAIM_ALERTS_ENABLED", True
    )
    rfa_lookback_days = int(os.environ.get("MFL_RFA_LOOKBACK_DAYS", str(lookback)))
    taxi_cut_alerts_enabled = env_bool("MFL_TAXI_CUT_ALERTS_ENABLED", True)
    taxi_cut_lookback_days = int(
        os.environ.get("MFL_TAXI_CUT_LOOKBACK_DAYS", str(lookback))
    )

    connect = mfl_connect_settings()
    if connect is None:
        miss = ", ".join(missing_mfl_connect_env_names())
        logger.error(
            "Missing required env: %s. %s",
            miss,
            mfl_connect_env_help_suffix(),
        )
        return 1
    host, year, league_id = connect
    season_year = int(year)

    mfl = MflClient(
        host=host,
        year=year,
        league_id=league_id,
        api_key=os.environ.get("MFL_API_KEY") or None,
        user_agent=os.environ.get("MFL_USER_AGENT") or None,
        players_cache_path=players_cache,
    )
    updated_reports_state = False
    updated_rfa_state = False
    updated_taxi_cut_state = False
    # Freeze schedule gates at process start so a pre-3pm ET poll cannot
    # cross into the Saturday window mid-fetch and race a 3pm poll.
    schedule_now_et = datetime.now(ZoneInfo("America/New_York"))
    try:
        pending_posts, updated = await poll_trades_for_new_messages(
            mfl,
            seen,
            lookback_days=lookback,
            announce_pending=announce_pending,
            announce_max_age_hours=announce_max_age,
            season_year=season_year,
            notify_once_per_trade=notify_once_per_trade,
            announce_trade_bait=announce_trade_bait,
            announce_draft_picks=announce_draft_picks,
        )
        weekly_report_payloads: list[tuple[str, str, int]] = []
        if weekly_reports_enabled:
            now_et = schedule_now_et
            as_of_line = f"As of {_as_of_label_et(now_et)}"
            if _is_weekly_reports_due(now_et):
                current_week_key = _current_week_key_et(now_et)
                should_post_weekly, weekly_state_changed = claim_weekly_reports_week(
                    reports_state_path,
                    current_week_key,
                    load_last=_load_last_weekly_reports_week_key,
                    save_last=_save_last_weekly_reports_week_key,
                )
                if weekly_state_changed:
                    updated_reports_state = True
                if should_post_weekly:
                    league_json = await mfl.fetch_league()
                    franchise_names = franchise_names_from_league(league_json)
                    if weekly_reports_include_top_traders:
                        lookback_days = current_season_lookback_days(season_year)
                        await mfl.sleep_between_exports()
                        transactions = await mfl.fetch_transactions_trade_days(
                            lookback_days
                        )
                        top_traders_text = format_top_traders_text(
                            top_trader_counts(transactions, dedupe_by_trade=True),
                            franchise_names,
                            title="Top Traders This Year",
                            week_of_label=now_et.date().isoformat(),
                            disclaimer=(
                                "Disclaimer: this includes some test trades from early in the year."
                            ),
                            top_n=0,
                        )
                        top_description = (
                            top_traders_text.split("\n\n", 1)[1]
                            if "\n\n" in top_traders_text
                            else top_traders_text
                        )
                        top_description = f"{as_of_line}\n\n{top_description}"
                        weekly_report_payloads.append(
                            ("Top Traders This Year", top_description, 15844367)
                        )

                    if weekly_reports_include_draft_picks:
                        await mfl.sleep_between_exports()
                        assets_json = await mfl.fetch_assets()
                        current_map, future_map = draft_picks_by_franchise(assets_json)
                        draft_report_text = format_draft_picks_report_text(
                            franchise_names,
                            current_map,
                            future_map,
                            report_season_year=season_year,
                        )
                        draft_chunks = _chunk_text_by_sections(draft_report_text, max_len=3900)
                        total_chunks = len(draft_chunks)
                        for index, chunk in enumerate(draft_chunks, start=1):
                            chunk_title = "Draft Picks Report (Future)"
                            if total_chunks > 1:
                                chunk_title = (
                                    "Draft Picks Report (Future) "
                                    f"({index}/{total_chunks})"
                                )
                            chunk_with_as_of = f"{as_of_line}\n\n{chunk}"
                            weekly_report_payloads.append(
                                (chunk_title, chunk_with_as_of, 5793266)
                            )

                    if weekly_reports_include_roster_breakdown:
                        await mfl.sleep_between_exports()
                        rosters_json = await mfl.fetch_rosters()
                        roster_report = format_roster_breakdown_report_text(
                            franchise_names,
                            roster_slot_counts_by_franchise(rosters_json),
                            cap_available_by_franchise=cap_space_available_by_franchise(
                                league_json
                            ),
                        )
                        roster_description = (
                            f"{as_of_line}\n\n"
                            + (
                                roster_report.split("\n\n", 1)[1]
                                if "\n\n" in roster_report
                                else roster_report
                            )
                        )
                        weekly_report_payloads.append(
                            (
                                "Players by Team (Active / Taxi / IR / $ Cap Remain)",
                                roster_description,
                                3447003,
                            )
                        )

                    for report_title, report_description, report_color in weekly_report_payloads:
                        report_key = weekly_report_dedupe_key(
                            current_week_key, report_title
                        )
                        if report_key in seen:
                            continue
                        pending_posts.append(
                            (
                                report_key,
                                TradeMessagePayload(
                                    report_title,
                                    report_description,
                                    report_color,
                                ),
                            )
                        )

        if daily_roster_violations_enabled:
            now_violations = schedule_now_et
            open_slots = _open_roster_violations_slot_keys(now_violations)
            if open_slots:
                reports_state = _read_reports_state_json(reports_state_path)
                posted_slots = _posted_roster_violations_slots(reports_state)
                due_slots = [slot for slot in open_slots if slot not in posted_slots]
                if due_slots:
                    as_of_line = f"As of {_as_of_label_et(now_violations)}"
                    await mfl.sleep_between_exports()
                    league_json = await mfl.fetch_league()
                    franchise_names = franchise_names_from_league(league_json)
                    await mfl.sleep_between_exports()
                    rosters_json = await mfl.fetch_rosters()
                    await mfl.sleep_between_exports()
                    injuries_json = await mfl.fetch_injuries()
                    await mfl.sleep_between_exports()
                    standings_json = await mfl.fetch_league_standings()
                    await mfl.sleep_between_exports()
                    players_map = await mfl.get_players_map()
                    injuries_by_id = injury_status_by_player_id(injuries_json)
                    slot_limits = league_slot_limits(league_json)
                    violations_report = format_roster_violations_report_text(
                        franchise_names,
                        find_ir_eligibility_violations(
                            rosters_json,
                            injuries_by_id,
                            players_map,
                            eligible_statuses=ir_eligible_statuses_from_env(),
                        ),
                        find_slot_limit_violations(
                            rosters_json,
                            roster_limit=slot_limits["roster"],
                            taxi_limit=slot_limits["taxi"],
                            ir_limit=slot_limits["ir"],
                        ),
                        salary_cap_violations=find_salary_cap_violations(
                            franchise_salaries_from_standings(standings_json),
                            franchise_salary_caps_from_league(league_json),
                        ),
                        starter_requirement_violations=find_starter_requirement_violations(
                            rosters_json,
                            players_map,
                            position_minimums=starter_position_minimums(league_json),
                            lineup_size=starter_lineup_size(league_json),
                        ),
                    )
                    violations_description = (
                        f"{as_of_line}\n\n"
                        + (
                            violations_report.split("\n\n", 1)[1]
                            if "\n\n" in violations_report
                            else violations_report
                        )
                    )
                    has_violations = "No roster violations found." not in violations_report
                    for slot_key in due_slots:
                        report_key = f"ROSTER_VIOLATIONS|{slot_key}"
                        if has_violations and report_key not in seen:
                            pending_posts.append(
                                (
                                    report_key,
                                    TradeMessagePayload(
                                        ROSTER_VIOLATIONS_TITLE,
                                        violations_description,
                                        ROSTER_VIOLATIONS_COLOR,
                                    ),
                                )
                            )
                        posted_slots.add(slot_key)
                    today = now_violations.date()
                    retained: list[str] = []
                    for key in sorted(posted_slots):
                        date_part = key.split("|", 1)[0]
                        try:
                            key_date = datetime.strptime(date_part, "%Y-%m-%d").date()
                        except ValueError:
                            continue
                        if (today - key_date).days <= 14:
                            retained.append(key)
                    reports_state["last_roster_violations_slots"] = retained
                    reports_state.pop("last_roster_violations_date_et", None)
                    _write_reports_state_json(reports_state_path, reports_state)
                    updated_reports_state = True

        if sunday_active_roster_demote_report_enabled:
            now_demote = schedule_now_et
            if _is_sunday_active_roster_demote_report_due(now_demote):
                reports_state = _read_reports_state_json(reports_state_path)
                today_et = now_demote.date().isoformat()
                if (
                    reports_state.get("last_active_roster_demote_sunday_date_et")
                    != today_et
                ):
                    as_of_line = f"As of {_as_of_label_et(now_demote)}"
                    await mfl.sleep_between_exports()
                    league_json = await mfl.fetch_league()
                    franchise_names = franchise_names_from_league(league_json)
                    await mfl.sleep_between_exports()
                    rosters_json = await mfl.fetch_rosters()
                    await mfl.sleep_between_exports()
                    injuries_json = await mfl.fetch_injuries()
                    await mfl.sleep_between_exports()
                    players_map = await mfl.get_players_map()
                    demote_report = format_active_roster_can_be_demoted_report_text(
                        franchise_names,
                        find_active_roster_ir_suspended(
                            rosters_json,
                            injury_status_by_player_id(injuries_json),
                            players_map,
                        ),
                    )
                    demote_description = (
                        f"{as_of_line}\n\n"
                        + (
                            demote_report.split("\n\n", 1)[1]
                            if "\n\n" in demote_report
                            else demote_report
                        )
                    )
                    if len(demote_description) > 4096:
                        demote_description = demote_description[:4093] + "..."
                    demote_key = f"ACTIVE_ROSTER_DEMOTE|{today_et}"
                    if demote_key not in seen:
                        pending_posts.append(
                            (
                                demote_key,
                                TradeMessagePayload(
                                    ACTIVE_ROSTER_CAN_BE_DEMOTED_TITLE,
                                    demote_description,
                                    ACTIVE_ROSTER_CAN_BE_DEMOTED_COLOR,
                                ),
                            )
                        )
                    reports_state["last_active_roster_demote_sunday_date_et"] = today_et
                    _write_reports_state_json(reports_state_path, reports_state)
                    updated_reports_state = True

        if sunday_unpaid_report_enabled:
            now_sun = schedule_now_et
            if _is_sunday_unpaid_report_due(now_sun):
                reports_state = _read_reports_state_json(reports_state_path)
                today_et = now_sun.date().isoformat()
                if reports_state.get("last_unpaid_owners_sunday_date_et") != today_et:
                    await mfl.sleep_between_exports()
                    league_json = await mfl.fetch_league()
                    await mfl.sleep_between_exports()
                    accounting_json = await mfl.fetch_accounting()
                    franchise_names = franchise_names_from_league(league_json)
                    total_rounds = int(os.environ.get("MFL_DRAFT_ROUNDS", "6"))
                    traded_rounds = traded_own_future_pick_rounds_by_franchise(
                        league_json, target_year=2027, total_rounds=total_rounds
                    )
                    accounting_totals = accounting_balance_by_franchise(accounting_json)
                    unpaid_threshold = float(
                        os.environ.get("MFL_UNPAID_ACCOUNTING_THRESHOLD", "250")
                    )
                    report_text = format_traded_future_picks_with_accounting_report_text(
                        franchise_names,
                        traded_rounds,
                        accounting_totals,
                        target_year=2027,
                        accounting_balance_under=unpaid_threshold,
                    )
                    as_of_line = f"As of {_as_of_label_et(now_sun)}"
                    body = (
                        report_text.split("\n\n", 1)[1]
                        if "\n\n" in report_text
                        else report_text
                    )
                    sunday_key = f"SUNDAY_UNPAID|{today_et}"
                    if not body.startswith("No teams") and sunday_key not in seen:
                        disclaimer = (
                            "These teams owe the balance for 2027 for trading away 1 or more of "
                            "their 2027 picks. Note: this list could be outdated if MFL accounting "
                            "balance hasn't been updated."
                        )
                        description = f"{as_of_line}\n\n{disclaimer}\n\n{body}"
                        if len(description) > 4096:
                            description = description[:4093] + "..."
                        pending_posts.append(
                            (
                                sunday_key,
                                TradeMessagePayload(
                                    "Unpaid Owners / Traded Picks",
                                    description,
                                    15105570,
                                ),
                            )
                        )
                    reports_state["last_unpaid_owners_sunday_date_et"] = today_et
                    _write_reports_state_json(reports_state_path, reports_state)
                    updated_reports_state = True

        if top_scorers_report_enabled:
            now_scorers = schedule_now_et
            due_slates = due_top_scorer_slate_ids(now_scorers)
            if due_slates:
                reports_state = _read_reports_state_json(reports_state_path)
                posted_scorers = {
                    str(item)
                    for item in (reports_state.get("last_top_scorers_slots") or [])
                    if str(item).strip()
                }
                await mfl.sleep_between_exports()
                schedule_json = await mfl.fetch_nfl_schedule()
                week = nfl_week_from_schedule(schedule_json)
                games = parse_nfl_schedule_games(schedule_json)
                week_key = scoring_week_key(year, week, games)
                due_unposted = unposted_due_top_scorer_slate_ids(
                    due_slates, seen, week_key
                )
                if due_unposted:
                    await mfl.sleep_between_exports()
                    scores_json = await mfl.fetch_player_scores_week(
                        week=week or None
                    )
                    await mfl.sleep_between_exports()
                    live_json = await mfl.fetch_live_scoring(week=week or None)
                    await mfl.sleep_between_exports()
                    weekly_results_json = await mfl.fetch_weekly_results(
                        week=week or None
                    )
                    await mfl.sleep_between_exports()
                    players_map = await mfl.get_players_map()
                    scores = week_scores_from_exports(
                        scores_json,
                        live_json,
                        players_map,
                        weekly_results_json,
                    )
                    as_of_line = f"As of {_as_of_label_et(now_scorers)}"
                    changed = False
                    for slate_id in due_slates:
                        slot_key = f"{week_key}|{slate_id}"
                        report_key = top_scorers_dedupe_key(week_key, slate_id)
                        if report_key in seen:
                            posted_scorers.add(slot_key)
                            changed = True
                            continue
                        if not should_build_slate_report(slate_id, games):
                            continue
                        if not player_scores_ready_for_slate(
                            scores_json,
                            live_json,
                            games,
                            slate_id,
                            players_map,
                        ):
                            continue
                        ranked = top_scorers_by_position(
                            scores_for_slate(scores, games, slate_id)
                        )
                        if not ranked:
                            # MFL playerScores often lags gameSecondsRemaining=0.
                            if slot_key in posted_scorers:
                                posted_scorers.discard(slot_key)
                                changed = True
                            continue
                        title = top_scorers_title(slate_id, week=week)
                        report_text = format_top_scorers_report_text(
                            ranked, title=title
                        )
                        body = (
                            report_text.split("\n\n", 1)[1]
                            if "\n\n" in report_text
                            else report_text
                        )
                        description = f"{as_of_line}\n\n{body}"
                        if len(description) > 4096:
                            description = description[:4093] + "..."
                        pending_posts.append(
                            (
                                report_key,
                                TradeMessagePayload(
                                    title,
                                    description,
                                    TOP_SCORERS_COLOR,
                                ),
                            )
                        )
                        posted_scorers.add(slot_key)
                        changed = True
                    if changed:
                        reports_state["last_top_scorers_slots"] = sorted(
                            posted_scorers
                        )
                        _write_reports_state_json(
                            reports_state_path, reports_state
                        )
                        updated_reports_state = True

        if _is_points_leaderboard_due(schedule_now_et) and (
            points_leaderboard_report_enabled or top_rookie_report_enabled
        ):
            now_points = schedule_now_et
            points_date = now_points.date().isoformat()
            leaderboard_key = points_leaderboard_dedupe_key(points_date)
            lottery_key = lottery_balls_dedupe_key(points_date)
            rookie_key = top_rookie_dedupe_key(points_date)
            if points_leaderboard_report_enabled and (
                leaderboard_key not in seen or lottery_key not in seen
            ):
                await mfl.sleep_between_exports()
                standings_json = await mfl.fetch_league_standings()
                await mfl.sleep_between_exports()
                league_json = await mfl.fetch_league()
                franchise_names = franchise_names_from_league(league_json)
                ranked = rank_standings_best_to_worst(
                    standings_from_export(standings_json),
                    franchise_names,
                )
                if ranked:
                    as_of_points = f"As of {_as_of_label_et(now_points)}"
                    report_specs = (
                        (
                            leaderboard_key,
                            POINTS_LEADERBOARD_TITLE,
                            format_points_leaderboard_text(ranked, franchise_names),
                            POINTS_LEADERBOARD_COLOR,
                        ),
                        (
                            lottery_key,
                            LOTTERY_BALLS_TITLE,
                            format_lottery_balls_report_text(
                                lottery_ball_standings(ranked),
                                franchise_names,
                            ),
                            LOTTERY_BALLS_COLOR,
                        ),
                    )
                    for report_key, title, report_text, color in report_specs:
                        if report_key in seen:
                            continue
                        body = (
                            report_text.split("\n\n", 1)[1]
                            if "\n\n" in report_text
                            else report_text
                        )
                        description = f"{as_of_points}\n\n{body}"
                        if len(description) > 4096:
                            description = description[:4093] + "..."
                        pending_posts.append(
                            (
                                report_key,
                                TradeMessagePayload(title, description, color),
                            )
                        )

            if top_rookie_report_enabled and rookie_key not in seen:
                await mfl.sleep_between_exports()
                schedule_json = await mfl.fetch_nfl_schedule()
                week = nfl_week_from_schedule(schedule_json)
                games = parse_nfl_schedule_games(schedule_json)
                current_week_is_final = bool(games) and all(
                    game.is_final for game in games
                )
                last_week = last_completed_nfl_week(
                    week, current_week_is_final=current_week_is_final
                )
                if last_week is not None:
                    points_by_player: dict[str, float] = {}
                    for week_number in range(1, last_week + 1):
                        await mfl.sleep_between_exports()
                        week_scores = await mfl.fetch_player_scores_week(
                            week=str(week_number)
                        )
                        for player_id, points in player_points_by_id(
                            week_scores
                        ).items():
                            points_by_player[player_id] = (
                                points_by_player.get(player_id, 0.0) + points
                            )
                    await mfl.sleep_between_exports()
                    draft_json = await mfl.fetch_draft_results()
                    await mfl.sleep_between_exports()
                    rookie_players = await mfl.get_players_map()
                    leaders = top_rookies_by_round(
                        selected_draft_picks_from_results(draft_json),
                        points_by_player,
                        rookie_players,
                    )
                    if leaders:
                        rookie_text = format_top_rookie_by_round_text(leaders)
                        rookie_body = (
                            rookie_text.split("\n\n", 1)[1]
                            if "\n\n" in rookie_text
                            else rookie_text
                        )
                        rookie_description = (
                            f"As of {_as_of_label_et(now_points)}\n\n{rookie_body}"
                        )
                        if len(rookie_description) > 4096:
                            rookie_description = rookie_description[:4093] + "..."
                        pending_posts.append(
                            (
                                rookie_key,
                                TradeMessagePayload(
                                    TOP_ROOKIE_BY_ROUND_TITLE,
                                    rookie_description,
                                    TOP_ROOKIE_BY_ROUND_COLOR,
                                ),
                            )
                        )

        if (
            _is_points_leaderboard_due(schedule_now_et)
            and positional_averages_report_enabled
        ):
            now_averages = schedule_now_et
            await mfl.sleep_between_exports()
            schedule_json = await mfl.fetch_nfl_schedule()
            current_week = nfl_week_from_schedule(schedule_json)
            games = parse_nfl_schedule_games(schedule_json)
            current_week_is_final = bool(games) and all(
                game.is_final for game in games
            )
            week_num = last_completed_nfl_week(
                current_week, current_week_is_final=current_week_is_final
            )
            if week_num is not None:
                week_text = str(week_num)
                averages_key = positional_averages_dedupe_key(year, week_text)
                if averages_key not in seen:
                    if week_text != str(current_week).strip():
                        await mfl.sleep_between_exports()
                        schedule_json = await mfl.fetch_nfl_schedule(week=week_text)
                        games = parse_nfl_schedule_games(schedule_json)
                    week_is_final = bool(games) and all(
                        game.is_final for game in games
                    )
                    if week_is_final:
                        playing_teams = {
                            team_id
                            for game in games
                            for team_id in game.team_ids
                        }
                        await mfl.sleep_between_exports()
                        scores_json = await mfl.fetch_player_scores_week(week=week_text)
                        live_points: dict[str, float] = {}
                        if week_text == str(current_week).strip():
                            await mfl.sleep_between_exports()
                            live_json = await mfl.fetch_live_scoring(week=week_text)
                            live_points = parse_live_scoring_points(live_json)
                        await mfl.sleep_between_exports()
                        averages_players = await mfl.get_players_map()
                        averages = positional_averages_for_playing_teams(
                            team_position_scores_from_exports(
                                scores_json,
                                averages_players,
                                live_points,
                            ),
                            playing_teams,
                        )
                        if averages:
                            await mfl.sleep_between_exports()
                            averages_league = await mfl.fetch_league()
                            franchise_names = franchise_names_from_league(
                                averages_league
                            )
                            await mfl.sleep_between_exports()
                            averages_rosters = await mfl.fetch_rosters(week=week_text)
                            await mfl.sleep_between_exports()
                            weekly_json = await mfl.fetch_weekly_results(
                                week=week_text
                            )
                            adjustments = bye_adjustments_for_franchises(
                                averages_rosters,
                                averages_players,
                                playing_teams,
                                averages,
                                week_scores_by_franchise(weekly_json),
                                franchise_names,
                            )
                            averages_text = format_positional_averages_text(
                                averages,
                                week=week_text,
                                adjustments=adjustments,
                            )
                            averages_body = (
                                averages_text.split("\n\n", 1)[1]
                                if "\n\n" in averages_text
                                else averages_text
                            )
                            averages_description = (
                                f"As of {_as_of_label_et(now_averages)}\n\n"
                                f"{averages_body}"
                            )
                            if len(averages_description) > 4096:
                                averages_description = (
                                    averages_description[:4093] + "..."
                                )
                            pending_posts.append(
                                (
                                    averages_key,
                                    TradeMessagePayload(
                                        positional_averages_title(week_text),
                                        averages_description,
                                        POSITIONAL_AVERAGES_COLOR,
                                    ),
                                )
                            )

        if _is_playoff_picture_due(schedule_now_et) and playoff_picture_report_enabled:
            now_playoff = schedule_now_et
            playoff_date = now_playoff.date().isoformat()
            playoff_key = playoff_picture_dedupe_key(playoff_date)
            if playoff_key not in seen:
                await mfl.sleep_between_exports()
                standings_json = await mfl.fetch_standings()
                await mfl.sleep_between_exports()
                league_json = await mfl.fetch_league()
                franchise_names = franchise_names_from_league(league_json)
                seeded = seed_playoff_picture(
                    playoff_teams_from_exports(standings_json, league_json),
                    franchise_names,
                )
                if seeded:
                    bye_count = sum(1 for row in seeded if row.has_first_round_bye)
                    if bye_count != FIRST_ROUND_BYE_COUNT:
                        logger.warning(
                            "Playoff picture bye count is %s; rulebook expects %s "
                            "division winners",
                            bye_count,
                            FIRST_ROUND_BYE_COUNT,
                        )
                    report_text = format_playoff_picture_text(seeded, franchise_names)
                    body = (
                        report_text.split("\n\n", 1)[1]
                        if "\n\n" in report_text
                        else report_text
                    )
                    description = f"As of {_as_of_label_et(now_playoff)}\n\n{body}"
                    if len(description) > 4096:
                        description = description[:4093] + "..."
                    pending_posts.append(
                        (
                            playoff_key,
                            TradeMessagePayload(
                                PLAYOFF_PICTURE_TITLE,
                                description,
                                PLAYOFF_PICTURE_COLOR,
                            ),
                        )
                    )

        if _is_playoff_picture_due(schedule_now_et) and bowl_bracket_report_enabled:
            now_bowls = schedule_now_et
            bowl_key = bowl_bracket_dedupe_key(now_bowls.date().isoformat())
            if bowl_key not in seen:
                await mfl.sleep_between_exports()
                bowl_standings = await mfl.fetch_standings()
                await mfl.sleep_between_exports()
                bowl_league = await mfl.fetch_league()
                bowl_names = franchise_names_from_league(bowl_league)
                bowl_teams = playoff_teams_from_exports(bowl_standings, bowl_league)
                if len(bowl_teams) != LEAGUE_TEAM_COUNT:
                    logger.warning(
                        "Bowl brackets skipped: standings have %s teams; expected %s",
                        len(bowl_teams),
                        LEAGUE_TEAM_COUNT,
                    )
                else:
                    report_text = format_bowl_bracket_text(bowl_teams, bowl_names)
                    if report_text:
                        body = (
                            report_text.split("\n\n", 1)[1]
                            if "\n\n" in report_text
                            else report_text
                        )
                        description = f"As of {_as_of_label_et(now_bowls)}\n\n{body}"
                        if len(description) > 4096:
                            description = description[:4093] + "..."
                        pending_posts.append(
                            (
                                bowl_key,
                                TradeMessagePayload(
                                    BOWL_BRACKET_TITLE,
                                    description,
                                    BOWL_BRACKET_COLOR,
                                ),
                            )
                        )

        if rfa_report_enabled:
            now_rfa = schedule_now_et
            as_of_rfa = f"As of {_as_of_label_et(now_rfa)}"
            rfa_state = load_rfa_state(rfa_state_path)
            await mfl.sleep_between_exports()
            players = await mfl.get_players_map()
            top32_ids = fetch_top32_player_ids(players)
            if top32_ids is None:
                logger.warning("RFA report skipped: could not load top-32 players from Sheets")
            else:
                await mfl.sleep_between_exports()
                league_json = await mfl.fetch_league()
                franchise_names = franchise_names_from_league(league_json)
                await mfl.sleep_between_exports()
                rosters_json = await mfl.fetch_rosters()
                salaries = player_salaries_by_franchise(rosters_json)
                await mfl.sleep_between_exports()
                fa_txs = await mfl.fetch_transactions_by_type(
                    "FREE_AGENT",
                    days=rfa_lookback_days,
                )
                await mfl.sleep_between_exports()
                bbid_txs = await mfl.fetch_transactions_by_type(
                    "BBID_WAIVER",
                    days=rfa_lookback_days,
                )
                await mfl.sleep_between_exports()
                adjustments_json = await mfl.fetch_salary_adjustments()
                dropped_salary_rows: list[tuple[str, float]] = []
                for adjustment in parse_salary_adjustments(adjustments_json):
                    parsed = parse_dropped_adjustment_details(adjustment.description)
                    if parsed is None:
                        continue
                    label, salary, _years_left = parsed
                    dropped_salary_rows.append(
                        (label, salary, adjustment.franchise_id, adjustment.timestamp)
                    )
                fa_moves = parse_free_agent_moves(fa_txs)
                bbid_claims = parse_bbid_waiver_claims(bbid_txs)
                updated_state, invalid_claims, list_changed = update_rfa_state(
                    rfa_state,
                    top32_player_ids=top32_ids,
                    current_salaries_by_franchise=salaries,
                    franchise_names=franchise_names,
                    free_agent_moves=fa_moves,
                    bbid_claims=bbid_claims,
                    players_map=players,
                    dropped_salary_rows=dropped_salary_rows,
                )

                should_post_weekly = False
                if _is_weekly_reports_due(now_rfa):
                    week_key = _current_week_key_et(now_rfa)
                    if week_key != str(updated_state.get("last_rfa_weekly_week_key") or ""):
                        should_post_weekly = True
                        updated_state["last_rfa_weekly_week_key"] = week_key

                should_post_report = list_changed or should_post_weekly
                if should_post_report:
                    report_text = format_rfa_report_text(
                        updated_state.get("active_rfas") or {},
                        players,
                        as_of_line=as_of_rfa,
                    )
                    if len(report_text) > 4096:
                        report_text = report_text[:4093] + "..."
                    dedupe_suffix = (
                        f"WEEKLY|{updated_state.get('last_rfa_weekly_week_key')}"
                        if should_post_weekly and not list_changed
                        else f"CHANGE|{updated_state.get('list_fingerprint')}"
                    )
                    report_key = f"RFA_REPORT|{dedupe_suffix}"
                    if report_key not in seen:
                        pending_posts.append(
                            (
                                report_key,
                                TradeMessagePayload(
                                    RFA_REPORT_TITLE,
                                    report_text,
                                    RFA_REPORT_COLOR,
                                ),
                            )
                        )
                    try:
                        sync_rfa_sheet(updated_state.get("active_rfas") or {}, players)
                    except Exception:
                        logger.exception("Failed syncing RFA Google Sheet")

                if rfa_invalid_claim_alerts_enabled:
                    for claim in invalid_claims:
                        key = invalid_claim_fingerprint(claim)
                        if key in seen:
                            continue
                        description = format_invalid_rfa_claim_text(
                            claim, players, franchise_names
                        )
                        pending_posts.append(
                            (
                                key,
                                TradeMessagePayload(
                                    INVALID_RFA_CLAIM_TITLE,
                                    description,
                                    INVALID_RFA_CLAIM_COLOR,
                                ),
                            )
                        )

                save_rfa_state(rfa_state_path, updated_state)
                updated_rfa_state = True

        if taxi_cut_alerts_enabled or weekly_reports_include_taxi_cut_refunds:
            now_taxi = schedule_now_et
            as_of_taxi = f"As of {_as_of_label_et(now_taxi)}"
            taxi_state = load_taxi_cut_state(taxi_cut_state_path)
            await mfl.sleep_between_exports()
            league_json = await mfl.fetch_league()
            franchise_names = franchise_names_from_league(league_json)
            taxi_percent = include_taxi_salary_percent(league_json)
            await mfl.sleep_between_exports()
            rosters_json = await mfl.fetch_rosters()
            current_taxi = taxi_players_from_rosters(rosters_json)
            non_taxi_roster = non_taxi_roster_players_from_rosters(rosters_json)
            await mfl.sleep_between_exports()
            fa_txs = await mfl.fetch_transactions_by_type(
                "FREE_AGENT",
                days=taxi_cut_lookback_days,
            )
            await mfl.sleep_between_exports()
            taxi_history_days = max(
                taxi_cut_lookback_days,
                current_season_lookback_days(season_year),
            )
            taxi_txs = await mfl.fetch_transactions_by_type(
                "TAXI",
                days=taxi_history_days,
            )
            await mfl.sleep_between_exports()
            adjustments_json = await mfl.fetch_salary_adjustments()
            await mfl.sleep_between_exports()
            players = await mfl.get_players_map()
            fa_drops = [
                move
                for move in parse_free_agent_moves(fa_txs)
                if not move.is_add
            ]
            updated_taxi_state, new_taxi_cuts = update_taxi_cut_state(
                taxi_state,
                current_taxi_players=current_taxi,
                free_agent_drops=fa_drops,
                salary_adjustments=parse_salary_adjustments(adjustments_json),
                players_map=players,
                taxi_percent=taxi_percent,
                now_ts=int(time.time()),
                non_taxi_roster_players=non_taxi_roster,
                taxi_squad_moves=parse_taxi_squad_moves(taxi_txs),
            )

            if taxi_cut_alerts_enabled:
                unseen_cuts = [
                    cut
                    for cut in new_taxi_cuts
                    if taxi_cut_alert_fingerprint(cut) not in seen
                ]
                for cut_group in group_taxi_cuts_for_alerts(unseen_cuts):
                    keys = [taxi_cut_alert_fingerprint(cut) for cut in cut_group]
                    pending_posts.append(
                        (
                            keys,
                            TradeMessagePayload(
                                TAXI_CUT_ALERT_TITLE,
                                format_taxi_cut_alert_text(
                                    cut_group, franchise_names
                                ),
                                TAXI_CUT_ALERT_COLOR,
                            ),
                        )
                    )

            if weekly_reports_include_taxi_cut_refunds and _is_weekly_reports_due(
                now_taxi
            ):
                week_key = _current_week_key_et(now_taxi)
                if week_key != str(updated_taxi_state.get("last_weekly_week_key") or ""):
                    pending_rows = unreimbursed_taxi_cuts(updated_taxi_state)
                    if pending_rows:
                        report_text = format_taxi_cut_weekly_report_text(
                            pending_rows,
                            franchise_names,
                        )
                        body = (
                            report_text.split("\n\n", 1)[1]
                            if "\n\n" in report_text
                            else report_text
                        )
                        description = f"{as_of_taxi}\n\n{body}"
                        if len(description) > 4096:
                            description = description[:4093] + "..."
                        report_key = f"WEEKLY_REPORT|{week_key}|{TAXI_CUT_WEEKLY_TITLE}"
                        if report_key not in seen:
                            pending_posts.append(
                                (
                                    report_key,
                                    TradeMessagePayload(
                                        TAXI_CUT_WEEKLY_TITLE,
                                        description,
                                        TAXI_CUT_WEEKLY_COLOR,
                                    ),
                                )
                            )
                    updated_taxi_state["last_weekly_week_key"] = week_key

            save_taxi_cut_state(taxi_cut_state_path, updated_taxi_state)
            updated_taxi_cut_state = True
    except httpx.HTTPStatusError as exc:
        logger.exception("Upstream HTTP error: %s", exc)
        return 1
    except Exception:
        logger.exception("Upstream fetch failed")
        return 1
    finally:
        await mfl.aclose()

    headers = {
        "Authorization": f"Bot {token}",
        "User-Agent": "DiscordBot (https://github.com/discord/discord-api-docs, 1.0)",
        "Content-Type": "application/json",
    }
    async with httpx.AsyncClient(
        verify=certifi.where(),
        timeout=60.0,
        headers=headers,
    ) as dclient:
        for key_or_keys, payload in pending_posts:
            keys = (
                [key_or_keys]
                if isinstance(key_or_keys, str)
                else [str(key) for key in key_or_keys]
            )
            ok = await _post_embed_return_ok(dclient, channel_id, payload)
            if not ok:
                if updated:
                    save_seen(seen_path, seen)
                return 1
            for key in keys:
                seen.add(key)
            updated = True

    if updated:
        save_seen(seen_path, seen)
        logger.info("Updated dedupe state (%s keys)", len(seen))
    if updated_reports_state:
        logger.info("Updated weekly reports state")
    if updated_rfa_state:
        logger.info("Updated RFA report state")
    if updated_taxi_cut_state:
        logger.info("Updated taxi-cut refund state")
    return 0


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)
    raise SystemExit(asyncio.run(_async_main()))


if __name__ == "__main__":
    main()
