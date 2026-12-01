# feedpulse — common tasks. `make help` lists them.
COMPOSE ?= docker compose
PYTHON  ?= python3

.PHONY: help demo down status alerts reload validate classify new render test

help:            ## list targets
	@grep -E "^[a-z]+:.*##" $(MAKEFILE_LIST) | sed -E "s/:.*## /\t/"

demo:            ## start the demo fleet + feedpulse + Prometheus + Loki + Grafana (http://localhost:3000)
	$(COMPOSE) up -d --build
	@echo "Grafana: http://localhost:3000  (states settle in ~3 minutes; alerts ~2 minutes after that)"

down:            ## stop the demo and delete its volumes
	$(COMPOSE) down -v

status:          ## print the per-tenant verdict table
	$(COMPOSE) exec feedpulse python -m feedpulse status

alerts:          ## follow the notifications Grafana sends (fire / resolve)
	$(COMPOSE) logs -f alert-sink

reload:          ## after editing a connector pack: re-render Grafana and restart the exporter
	$(COMPOSE) up -d --force-recreate render feedpulse grafana

validate:        ## check one connector against the live demo systems: make validate NAME=edr-vendor-a
	@test -n "$(NAME)" || (echo "usage: make validate NAME=<connector>"; exit 1)
	$(COMPOSE) exec feedpulse python -m feedpulse validate $(NAME)

classify:        ## which cause a log line gets: make classify NAME=saas-audit-b LINE="QuotaExhausted ..."
	@test -n "$(NAME)" || (echo "usage: make classify NAME=<connector> LINE=\"<log line>\""; exit 1)
	$(PYTHON) -m feedpulse classify $(NAME) "$(LINE)"

new:             ## scaffold a connector pack: make new NAME=my-connector
	@test -n "$(NAME)" || (echo "usage: make new NAME=<connector>"; exit 1)
	$(PYTHON) -m feedpulse new $(NAME)

render:          ## write Grafana provisioning to build/grafana
	$(PYTHON) -m feedpulse render --out build/grafana

test:            ## run the unit tests
	$(PYTHON) -m pytest -q
