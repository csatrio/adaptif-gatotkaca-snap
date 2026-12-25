# TODO

- Repository URL and other crates.io metadata: waits on a user decision.
- `gatotkaca-web` on the shim (`temporary_planning/runtime.md`, phases 6 and 7): waits on the user's go. A first run passes all 1174 tests; the
  24 long ones, the repetition and the comparison by name are phase 6.
- A task woken by a running task starts on another thread at once (`PARITY.md`, E6), where tokio waits for the end of that poll. In
  `clients::chrome::a_session_of_a_page_goes_on_while_the_server_stops` the server's two last frames then leave in two packets, Chrome falls
  silent, and the test takes 31 s instead of 1.5 s in one run of three. tokio's rule cures it (0 of 129 runs): waits on the user.
- `shutdown` of a TCP stream that is shut down already is an error on macOS, as in smol, and `Ok` in tokio (N7): waits on the user.
- Run the tests on Windows and Linux; so far they are only compiled there (`just check-cross`): waits on a machine.
