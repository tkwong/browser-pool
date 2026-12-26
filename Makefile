# Small helper to inline allocator/main.py into the ConfigMap before apply.
# Avoids hand-syncing two copies of the script.

KUBECTL ?= kubectl
NS      ?= browser-pool
# Deploy entry point. NOTE (2026-06-16 Proxmox migration): k3s now runs INSIDE a
# VM ("k3s-browser-pool", LAN 192.168.68.50, login debian + sudo k3s kubectl),
# reached by jumping through the Proxmox host (Tailscale "proxmox" =
# root@100.74.210.36). `remote-apply` below assumes k3s-on-target and does NOT
# perform that jump — it needs rework before it works against the VM topology
# (see CLAUDE.md). Until then deploy single objects manually over the jump.
# Override per call: `make remote-apply ML110=root@your-node`.
# NOTE: this variable is a legacy name for the *deploy target* (the Proxmox
# jump host), NOT the ml110 browser node added in 2026-09. They are different
# machines on different subnets — do not point this at the browser node.
ML110   ?= root@100.74.210.36

.PHONY: help bundle apply restart status logs unit smoke integration clean

help:
	@echo "Targets:"
	@echo "  make bundle           # render k8s/20-allocator.yaml with main.py inlined"
	@echo "  make apply            # kubectl apply -f the rendered manifests"
	@echo "  make unit             # allocator pure-logic tests (no cluster)"
	@echo "  make restart          # restart allocator + chrome-vnc (pick up new code/image)"
	@echo "  make status           # kubectl get all -n $(NS)"
	@echo "  make logs             # tail allocator logs"
	@echo "  make smoke            # run tests/smoke.py (pure httpx, fast — REST surface)"
	@echo "  make integration      # run clients/mcp/test-integration.mjs (Playwright, slow — real nav + content)"
	@echo "  make clean            # delete the namespace"

# Render the allocator ConfigMap with main.py inlined into a tmp directory.
build/k8s/20-allocator.rendered.yaml: allocator/main.py k8s/20-allocator.yaml
	@mkdir -p build/k8s
	@awk -v code_file="allocator/main.py" '\
		/{{ ALLOCATOR_MAIN_PY }}/ { \
			while ((getline line < code_file) > 0) print "    " line; \
			next; \
		} \
		{ print }' k8s/20-allocator.yaml > $@
	@echo "rendered -> $@"

# Render the chrome-vnc ConfigMap with control-sidecar.mjs inlined.
build/k8s/40-chrome-vnc-poc.rendered.yaml: scripts/control-sidecar.mjs k8s/40-chrome-vnc-poc.yaml
	@mkdir -p build/k8s
	@awk -v code_file="scripts/control-sidecar.mjs" '\
		/{{ CONTROL_SIDECAR_MJS }}/ { \
			while ((getline line < code_file) > 0) print "    " line; \
			next; \
		} \
		{ print }' k8s/40-chrome-vnc-poc.yaml > $@
	@echo "rendered -> $@"

bundle: build/k8s/20-allocator.rendered.yaml build/k8s/40-chrome-vnc-poc.rendered.yaml
	@cp k8s/00-namespace.yaml build/k8s/00-namespace.yaml
	@cp k8s/30-cloudflared-tunnel.yaml build/k8s/30-cloudflared-tunnel.yaml

apply: bundle
	$(KUBECTL) apply -f build/k8s/00-namespace.yaml
	$(KUBECTL) apply -f build/k8s/40-chrome-vnc-poc.rendered.yaml
	$(KUBECTL) apply -f build/k8s/20-allocator.rendered.yaml
	$(KUBECTL) apply -f build/k8s/30-cloudflared-tunnel.yaml

restart:
	$(KUBECTL) -n $(NS) rollout restart deploy/allocator
	$(KUBECTL) -n $(NS) rollout restart statefulset/chrome-vnc

status:
	$(KUBECTL) get all -n $(NS)

logs:
	$(KUBECTL) -n $(NS) logs -f deploy/allocator --tail=200

# Pure-logic allocator tests: no allocator, no cluster, no network. Needs uv
# because the system python3 has no fastapi (same reason as the smoke recipe
# in CLAUDE.md).
unit:
	uv run --quiet --with httpx --with fastapi --with 'pydantic>=2.9,<3' \
		python tests/test_pod_overrides.py
	uv run --quiet --with httpx --with fastapi --with 'pydantic>=2.9,<3' \
		python tests/test_ephemeral_only.py
	uv run --quiet --with httpx --with fastapi --with 'pydantic>=2.9,<3' \
		python tests/test_remote_viewer.py
	uv run --quiet --with httpx --with fastapi --with 'pydantic>=2.9,<3' \
		python tests/test_release_save_failure.py
	uv run --quiet --with httpx --with fastapi --with 'pydantic>=2.9,<3' \
		python tests/test_maintenance.py
	uv run --quiet --with httpx --with fastapi --with 'pydantic>=2.9,<3' \
		python tests/test_gpu_default.py
	uv run --quiet --with httpx --with fastapi --with 'pydantic>=2.9,<3' \
		python tests/test_lease_persistence.py
	uv run --quiet --with httpx --with fastapi --with 'pydantic>=2.9,<3' \
		--with cryptography --with websockets \
		python tests/test_vault.py
	python3 tests/test_native_worker.py
	node --test tests/test_native_control.mjs tests/test_cpu_checkpoint.mjs clients/mcp/test-release-reconnect.mjs tests/test_mcp_vault.mjs

smoke:
	python3 tests/smoke.py

# Full Playwright integration: actually connects CDP, navigates pages, asserts
# content rendered. Catches what smoke can't (anti-bot blocks, WS upgrade fail,
# profile inject not reaching context). Slower (~30-45s) — opt-in.
integration:
	cd clients/mcp && node test-integration.mjs

clean:
	$(KUBECTL) delete namespace $(NS) --wait=false

# Remote variants: scp this directory to ML110 and run `make apply` there.
remote-apply:
	ssh $(ML110) 'mkdir -p /root/browser-pool'
	rsync -a --delete --exclude build --exclude __pycache__ ./ $(ML110):/root/browser-pool/
	ssh $(ML110) 'cd /root/browser-pool && KUBECONFIG=/etc/rancher/k3s/k3s.yaml make apply'
