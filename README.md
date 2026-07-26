# KDB-FeedLab
kdb-style market-data pipeline that simulates FIX feeds, parses them via a feedhandler, publishes through a tickerplant, stores RDB/HDB data, and exposes gateway APIs with a live dashboard for L2 book state, sequence gaps, latency(p50,p95,p99), ops metrics and q/pandas/NumPy benchmarking.
