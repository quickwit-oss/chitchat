# Chitchat test

This project runs a simple chitchat server
to test the chitchat crate.


## Example

```bash
# First server
cargo run -- --listen_addr 127.0.0.1:10000
# Second server
cargo run -- --listen_addr 127.0.0.1:10001 --seed 127.0.0.1:10000
```

## Startup Flags that are optional 

With `--listen_addr 127.0.0.1:0`, the OS picks a free port. The node then prints
`READY <listen address>` to stdout once it listens, with the address to use as a
seed and for the API.

```bash 
--interval_ms <interval>
--node_id <node-id>
--public_addr <public-addr>
```
