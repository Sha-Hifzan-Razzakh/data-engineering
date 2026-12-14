"""Spark Structured Streaming jobs for Epic 1 P4 (E1-PR-28 onwards).

``cdc_to_silver`` turns the Debezium change topics into Delta ``silver_stream`` tables.
Decoding, validation, ordering and dead-letter shaping are plain functions over
DataFrames so they can be tested with a local Spark session; the Kafka source, the Kafka
dead-letter sink and the Delta MERGE are thin wrappers around them.
"""
