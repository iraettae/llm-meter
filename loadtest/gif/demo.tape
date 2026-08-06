# vhs tape for the README GIF: the terminal half. Recorded against a really-running stack
# while capture-grafana.sh screenshots the dashboard of the SAME run for the right half;
# assemble.sh puts them side by side and compresses ~2 minutes of real time into ~20 seconds.
# Nothing in the GIF is staged: every command runs for real when this tape is recorded.

Output loadtest/gif/terminal.mp4

Set Shell bash
Set FontSize 15
Set Width 1050
Set Height 800
Set Theme "Catppuccin Mocha"
Set TypingSpeed 40ms

Hide
Type "export DOCKER_HOST=unix://$HOME/.colima/default/docker.sock PATH=/opt/homebrew/bin:$PATH && clear"
Enter
Sleep 2s
Show

Type "make demo"
Enter
Sleep 32s

Type "make chaos SCENARIO=upstream-503"
Enter
Sleep 4s

Hide
Type "KEY=$(docker compose exec -T api python -m llm_meter.cli create-tenant --name gif --budget-usd 50 --rps 1000 --tokens-per-minute 10000000 2>/dev/null | grep -oE 'lm_[A-Za-z0-9_]+') && clear"
Enter
Sleep 6s
Show

Type `echo "provider is down; the breaker trips, then probes every 15s:" && for i in $(seq 1 50); do curl -s -o /dev/null -w '%{http_code} ' -m 5 -H "Authorization: Bearer $KEY" -H 'Content-Type: application/json' -d '{"model":"gpt-5.4","messages":[{"role":"user","content":"x"}],"max_tokens":4}' http://localhost:8000/v1/chat/completions; sleep 0.6; done; echo`
Enter
Sleep 40s

Type "make chaos SCENARIO=reset"
Enter
Sleep 3s

Type `echo "provider recovered; the next half-open probe closes the circuit:" && for i in $(seq 1 25); do curl -s -o /dev/null -w '%{http_code} ' -m 5 -H "Authorization: Bearer $KEY" -H 'Content-Type: application/json' -d '{"model":"gpt-5.4","messages":[{"role":"user","content":"x"}],"max_tokens":4}' http://localhost:8000/v1/chat/completions; sleep 0.7; done; echo`
Enter
Sleep 25s

Type "make reconcile-report | tail -n 6"
Enter
Sleep 8s
