#!/bin/bash
cd /home/paranoidi/projects/ytmusicfs
# Use uv to run tests
uv run python -m pytest tests/ -v --tb=short 2>&1
echo "---EXIT_CODE=$?"
