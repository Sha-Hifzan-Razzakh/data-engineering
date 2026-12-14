"""Berka replay: parse the PKDD'99 files, shift dates by 28 years, and feed ``src`` day by day.

``replay init`` stages the whole dataset in the ``replay`` schema; ``replay advance`` moves one
replay day at a time into ``src`` inside a single transaction per day.
"""
