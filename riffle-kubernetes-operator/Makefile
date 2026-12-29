PROFILE := riffle-dev
NAMESPACE := riffle-system
export KUBECONFIG := $(CURDIR)/.local/kubeconfig
KUBECTL := kubectl --context=$(PROFILE) --namespace=$(NAMESPACE)
MINIKUBE := minikube -p $(PROFILE)

.NOTPARALLEL:
.PHONY: up start images runtime operator install reload demo ephemeral status build lint check stop

up: start images install demo

start:
	@mkdir -p .local && chmod 700 .local
	@if $(MINIKUBE) status >/dev/null 2>&1; then \
	    echo "Using running Minikube profile $(PROFILE)"; \
	else \
	    $(MINIKUBE) start --driver=docker --container-runtime=docker --nodes=2 --cpus=4 --memory=5120 --kubernetes-version=v1.37.0; \
	fi
	@if [ "$$($(KUBECTL) get nodes -o name | wc -l)" -lt 2 ]; then \
	    echo "The default coordinator pair needs two hosts. Run: $(MINIKUBE) node add" >&2; exit 1; \
	fi
	kubectl --context=$(PROFILE) -n kube-system rollout status deployment/coredns --timeout=120s

images: runtime operator

runtime:
	docker build $(if $(BINARIES),--build-context binaries="$(BINARIES)") -t riffle-dev:local -f Dockerfile.riffle ..
	$(MINIKUBE) image load --daemon --overwrite riffle-dev:local

operator:
	docker build -t riffle-operator:local .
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

ephemeral:
	$(KUBECTL) apply -f deploy/ephemeral.yaml
	$(KUBECTL) wait --for=condition=Ready rifflecluster/volume-demo --timeout=180s
	$(KUBECTL) get pvc

status:
	$(KUBECTL) get riffleclusters,pods,services

build:
	cargo build --locked

lint:
	cargo fmt --all --check
	cargo clippy --locked --all-targets -- -D warnings

check: lint build

stop:
	$(MINIKUBE) stop
