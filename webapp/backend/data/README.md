# Streaming sample events

`sample_events.jsonl` must contain one Event-JSON object per line, using the schema from plan section 5.2.

Preferred source: download `/Volumes/olist/raw/landing/stream_simulation/sample_events.jsonl` from Databricks and replace the starter file in this folder.

The starter file is schema-compatible so `POST /api/simulate` can send the next 10 events even before that download.
