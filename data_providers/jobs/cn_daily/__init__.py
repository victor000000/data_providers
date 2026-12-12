"""Session-dated mainland CN daily-close acquisition, staging and delivery.

One package job replaces the per-day ``.local/market-decNN-cn`` drivers. Every step takes
an explicit exchange session, keeps the established ``market-catchup-cn-YYYYMMDD`` run
layout, and preserves the no-replay and receipt rules of the earlier catch-ups.
"""
