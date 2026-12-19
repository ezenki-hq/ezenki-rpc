docker compose -f docker-compose.codex.yml up -d

docker compose -f docker-compose.codex.yml exec codex \
  codex --no-daemon --dangerously-bypass-approvals-and-sandbox