PROFILE := riffle-dev
NAMESPACE := riffle-system
export KUBECONFIG := $(CURDIR)/.local/kubeconfig
KUBECTL := kubectl --context=$(PROFILE) --namespace=$(NAMESPACE)
MINIKUBE := minikube -p $(PROFILE)
PYTHON := .venv/bin/python

.NOTPARALLEL:
.PHONY: up start images runtime operator install reload demo hostpath spill ephemeral test-ephemeral test-config test-resources test-scheduling status check smoke dev lint test stop

up: start images install demo

start:
	@mkdir -p .local && chmod 700 .local
	@if $(MINIKUBE) status >/dev/null 2>&1; then \
	    echo "Using running Minikube profile $(PROFILE)"; \
	else \
	    $(MINIKUBE) start --driver=docker --container-runtime=docker --cpus=4 --memory=5120 --kubernetes-version=v1.37.0; \
	fi
	kubectl --context=$(PROFILE) -n kube-system rollout status deployment/coredns --timeout=120s

images: runtime operator

runtime:
	docker build $(if $(BINARIES),--build-context binaries="$(BINARIES)") -t riffle-dev:local -f Dockerfile.riffle ..
	$(MINIKUBE) image load --daemon --overwrite riffle-dev:local

operator:
	docker build -t riffle-operator:local -f Dockerfile ..
	$(MINIKUBE) image load --daemon --overwrite riffle-operator:local

install:
	$(KUBECTL) create namespace $(NAMESPACE) --dry-run=client -o yaml | $(KUBECTL) apply -f -
	$(KUBECTL) apply -f deploy/crd.yaml
	$(KUBECTL) wait --for=condition=Established crd/riffleclusters.riffle.io --timeout=60s
	$(KUBECTL) apply -f deploy/operator.yaml
	$(KUBECTL) rollout status deployment/riffle-operator --timeout=120s

reload: operator
	$(KUBECTL) rollout restart deployment/riffle-operator
	$(KUBECTL) rollout status deployment/riffle-operator --timeout=120s

demo:
	@if [ -z "$$($(KUBECTL) get rifflecluster/demo --ignore-not-found -o name)" ]; then \
	    $(KUBECTL) create -f deploy/example.yaml; \
	fi
	$(KUBECTL) wait --for=condition=Ready rifflecluster/demo --timeout=180s

hostpath:
	$(MINIKUBE) ssh -- 'set -eu; for root in /data1/riffle /data2/riffle; do \
	    test ! -L "$$root"; \
	    if [ ! -e "$$root" ]; then sudo install -d -m 0700 -o 65532 -g 65532 "$$root"; fi; \
	    sudo setpriv --reuid=65532 --regid=65532 --clear-groups test -w "$$root"; \
	done'
	$(KUBECTL) apply -f deploy/hostpath.yaml
	$(KUBECTL) wait --for=condition=Ready rifflecluster/disk-demo --timeout=180s

spill: hostpath
	bash tests/spill.sh

ephemeral:
	$(KUBECTL) apply -f deploy/ephemeral.yaml
	$(KUBECTL) wait --for=condition=Ready rifflecluster/volume-demo --timeout=180s
	$(KUBECTL) get pvc

test-ephemeral:
	bash tests/ephemeral.sh

test-config:
	bash tests/config.sh

test-resources:
	bash tests/resources.sh

test-scheduling:
	bash tests/scheduling.sh

status:
	$(KUBECTL) get riffleclusters,pods,services

check:
	$(KUBECTL) exec -i deployment/riffle-operator -- python - demo-coordinator:21000 \
	    $$($(KUBECTL) get rifflecluster/demo -o jsonpath='{.spec.worker.replicas}') < tests/shuffle.py

smoke:
	bash tests/smoke.sh

dev:
	uv venv --allow-existing --python 3.13 .venv
	uv pip install --python $(PYTHON) -r requirements-dev.txt
	$(PYTHON) -m grpc_tools.protoc -I../riffle-proto/proto --python_out=. --grpc_python_out=. \
		--pyi_out=. --plugin=protoc-gen-mypy_grpc=.venv/bin/protoc-gen-mypy_grpc \
		--mypy_grpc_out=. uniffle.proto

lint: dev
	.venv/bin/ruff check .
	.venv/bin/ruff format --check .
	.venv/bin/ty check --python .venv

test: lint
	$(PYTHON) -m unittest discover -s tests -v

stop:
	$(MINIKUBE) stop
