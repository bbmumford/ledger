# Changelog

## [0.3.0](https://github.com/bbmumford/ledger/compare/v0.2.0...v0.3.0) (2026-12-13)


### ⚠ BREAKING CHANGES

* DialAddress no longer builds a URL for Proto "wss".

### Bug Fixes

* DialAddress builds the WebSocket URL for "ws", the transport name every producer writes ([791a5a9](https://github.com/bbmumford/ledger/commit/791a5a98adaff0a5351dc897a3e8f90240fece0d))

## [0.2.0](https://github.com/bbmumford/ledger/compare/v0.1.0...v0.2.0) (2026-12-13)


### ⚠ BREAKING CHANGES

* ReachRecord.NATType and NATObserved are removed; read NATMapping and NATFiltering.
* ledger's cache state store implements swarm's gossip StateStore and the whisper adapter goes, so nothing in ledger imports whisper

### Features

* ledger's cache state store implements swarm's gossip StateStore and the whisper adapter goes, so nothing in ledger imports whisper ([ca5dc51](https://github.com/bbmumford/ledger/commit/ca5dc5151521ffd6d97fd84bb0944e8d943c31b8))


### Bug Fixes

* ledger requires swarm v0.6.1, and go.mod and go.sum list what its packages build from, so it builds without a workspace ([60dfb85](https://github.com/bbmumford/ledger/commit/60dfb85eedbdd17c98d8a8a0d22a916655797405))


### Code Refactoring

* ReachRecord carries natMapping and natFiltering, and natType and natObserved go ([b6c770a](https://github.com/bbmumford/ledger/commit/b6c770a66347205dfd08ac4c7fbfd340ee4eaaad))

## [0.1.0](https://github.com/bbmumford/ledger/compare/v0.0.21...v0.1.0) (2026-11-26)


### ⚠ BREAKING CHANGES

* github.com/bbmumford/ledger/blob/distributed and blob/distributed/onchain are removed; import github.com/bbmumford/diststore/onchain instead.
* the JSON form of a record names the author key authorPubKey, and LADRecord's Go field is AuthorPubKey.
* Append and BatchAppend refuse a record that carries a signature and no Seq (ErrSignedWithoutSeq); sign such a record through AppendSigned or give it its Seq first.
* LADRecord's partition is named partitionId

### Features

* a record's author key is authorPubKey in the proto, the column and the JSON form ([daea600](https://github.com/bbmumford/ledger/commit/daea600a9bca8959fa31bd948c010b8f317eae1d))
* ledger no longer carries the blob/distributed packages ([45d9fdc](https://github.com/bbmumford/ledger/commit/45d9fdcd7824475ba02b3238058cd51b5a6a0645))


### Bug Fixes

* a ledger numbers a record before it is signed, inside the transaction that stores it ([6d11d1e](https://github.com/bbmumford/ledger/commit/6d11d1e5961c55c72be4d60ddf1195c766e54a21))
* go.mod requires whisper v0.0.20, the whisper release this module builds and tests against ([6a70d35](https://github.com/bbmumford/ledger/commit/6a70d35f02b731f161341b8999172ed09cebc849))
* LocalDBLedger stores every field of a record, so a replayed record keeps its author key and tombstone and still verifies ([a314ec3](https://github.com/bbmumford/ledger/commit/a314ec38f389b78fd04cf11e410d6c77521e14ef))


### Code Refactoring

* LADRecord's partition is named partitionId ([26d1764](https://github.com/bbmumford/ledger/commit/26d17648b9834abdb4a89fd6609b2ce0b18e7f3e))

## [0.0.21](https://github.com/bbmumford/ledger/compare/v0.0.20...v0.0.21) (2026-11-15)


### Bug Fixes

* build against published whisper v0.0.19 and aether ([acbd1f1](https://github.com/bbmumford/ledger/commit/acbd1f18143a15d0684861700a72c91fc98e6a0c))
* check every returned error and mark the unused code kept on purpose, so the release lint passes ([bf288ba](https://github.com/bbmumford/ledger/commit/bf288ba62cd58173594e7c77beba50791642a8a2))
