"""Shared streaming-frame guards."""

from streaming.labels import EVALUATION_COLUMNS


def without_evaluation_columns(frame):
    present = [column for column in EVALUATION_COLUMNS if column in frame.columns]
    if present:
        return frame.drop(*present)
    return frame


def with_event_time(frame, watermark_delay: str):
    return frame.withWatermark("event_timestamp", watermark_delay)
