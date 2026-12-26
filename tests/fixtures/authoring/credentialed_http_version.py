"""Candidate service contract: authenticated GET returns version/count metadata."""
from rflow import DAG, http_version

with DAG('trusted') as workflow:
    http_version(resource='orders_connection')
