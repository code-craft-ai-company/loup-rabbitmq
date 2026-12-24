- `unit/`: Loup tests, run by `tools/test.sh`.
- `harness/`: real client libraries against the built server.
- `upstream/`: RabbitMQ 4.4.2's own test sources, unchanged (`tools/vendor_tests.py`; files holding private keys are left
  out). They are Erlang Common Test suites that start Erlang nodes, so they do not run against this server; they are the
  reference our tests are written from.
