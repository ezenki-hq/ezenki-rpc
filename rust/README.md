# ezenki-rpc

Transport-independent asynchronous core for Ezenki RPC. This crate defines
logical protocol frames and a Tokio session over an application-provided
transport. It does not include a wire codec or transport binding.

Protocol: https://github.com/ezenki-hq/ezenki-rpc/blob/main/docs/overview.md
