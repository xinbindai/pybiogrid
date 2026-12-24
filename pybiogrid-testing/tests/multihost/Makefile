.PHONY: up down test clean logs

HERE := $(shell pwd)

up:
	./provision.sh

test:
	PYBIOGRID_NODES=$(HERE)/nodes.yaml \
	PYBIOGRID_COMPOSE_DIR=$(HERE) \
	pytest $(HERE) -v

# The failure-injection tests need to stop and start containers, so they are
# opt-in: they make the cluster briefly unusable for anything else.
test-chaos:
	PYBIOGRID_NODES=$(HERE)/nodes.yaml \
	PYBIOGRID_COMPOSE_DIR=$(HERE) \
	PYBIOGRID_ALLOW_CHAOS=1 \
	pytest $(HERE) -v -m chaos

logs:
	docker compose logs --tail=50

down:
	docker compose down -v

clean: down
	rm -rf keys nodes.yaml
