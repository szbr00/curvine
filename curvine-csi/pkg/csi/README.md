# pkg/csi layout

The package stays a single Go package so the lifecycle, mount-state and FUSE
state machines can share their invariants directly. Files are grouped by prefix:

- `driver.go`, `identity.go`, `config.go`, `validator.go`, `version.go`:
  CSI service registration, configuration and identity/capability surface.
- `controller.go`, `k8s_client.go`, `utils.go`: controller-side volume
  provisioning/deletion and Kubernetes API clients.
- `node.go`, `mount_state.go`, `lifecycle_lock.go`, `volume_handle.go`,
  `volume_lookup.go`: embedded node lifecycle, Secret/reference state machine
  and per-mount serialization.
- `fuse_*.go`, `hot_restart_control.go`: FUSE process supervision, readiness,
  mount validation/cleanup, D2 hot-restart control and D1 observability.
- `mount_cleanup.go`, `reconcile.go`: host mount cleanup and conservative
  orphan reconciliation.
- `standalone_*.go`, `node_standalone.go`: legacy standalone mode (kept
  separate by filename prefix and scheduled for phase-out).
- `*_test.go`: named by the behavior they cover; phase-prefixed names were
  replaced with domain names.

Shared test fixtures live in `testmain_test.go`; harness and cluster-level
scenarios live under `env/scripts/`.
