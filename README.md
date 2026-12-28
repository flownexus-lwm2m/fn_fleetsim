# fn_fleetsim

Standalone, vendor-neutral Lightweight M2M (LwM2M) fleet simulator written in
Rust.

## Quickstart

```console
$ cargo build --release
$ (cd firmware/zephyr-client && west build -p always -b native_sim/native/64 -d build . && west build -p always -b native_sim/native/64 -d build-queue . -- -DEXTRA_CONF_FILE=overlay-queue.conf)
$ target/release/fn_fleetsim validate --config examples/demo.yaml
$ target/release/fn_fleetsim run --config examples/demo.yaml --target local
$ target/release/fn_fleetsim wait --registered all --timeout 60s && target/release/fn_fleetsim status --endpoints
```

## Documentation

Build the Sphinx documentation locally with `make docs` or `uv run sphinx-build -E -W doc/source doc/build/html` (see `doc/source/`). Run `make help` for build, test, firmware, and run shortcuts.

- **License:** Apache-2.0
