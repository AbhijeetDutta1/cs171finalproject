PY    ?= python3
NODES  = 1 2 3 4 5

.PHONY: start add delete pause resume killall clean

start:
	@for k in $(NODES); do \
		nohup $(PY) node.py $$k > node_$$k.out 2>&1 & echo $$! >> .pids; \
	done
	@echo "started nodes $(NODES)  (console output in node_<k>.out)"

add:
	@$(PY) cli.py add $(NODE) $(SONG)

delete:
	@$(PY) cli.py delete $(NODE) $(SONG)

pause:
	@$(PY) cli.py pause $(NODE)

resume:
	@$(PY) cli.py resume $(NODE)

killall:
	@-[ -f .pids ] && kill $$(cat .pids) 2>/dev/null; rm -f .pids
	@-pkill -f "node.py [1-5]" 2>/dev/null; true
	@echo "killed all nodes"

clean:
	@rm -f playlist_*.txt changes_*.log messages_*.log node_*.out .pids
	@echo "cleaned"
