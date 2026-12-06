# Changelog

## [0.2.0](https://github.com/rodrigomcoelho/airflow-rust/compare/v0.1.1...v0.2.0) (2026-12-06)


### Features

* **ui-api:** freeze the UI contract and add the shared API layer ([8e4ea84](https://github.com/rodrigomcoelho/airflow-rust/commit/8e4ea848b25c64fcff90329cc1a1afeae3940236))
* **ui-api:** freeze the UI contract and add the shared API layer ([#19](https://github.com/rodrigomcoelho/airflow-rust/issues/19)) ([581c738](https://github.com/rodrigomcoelho/airflow-rust/commit/581c738d97ecbf5c0edd6df8d9e22c504e8f1a5e))
* **ui-data:** add the Dioxus query cache and native /ui/api data layer ([#30](https://github.com/rodrigomcoelho/airflow-rust/issues/30)) ([a30d85c](https://github.com/rodrigomcoelho/airflow-rust/commit/a30d85c8a542358a207f66fdaf0cd235c59cd5b7))
* **ui-forms:** add the schema-driven flexible form primitives ([#25](https://github.com/rodrigomcoelho/airflow-rust/issues/25)) ([3988d1f](https://github.com/rodrigomcoelho/airflow-rust/commit/3988d1fe2c1a97d53fc41c03e39b14c3a9965a8a))
* **ui-grid:** add the Airflow 3.4.0 run x task grid ([#34](https://github.com/rodrigomcoelho/airflow-rust/issues/34)) ([569bed4](https://github.com/rodrigomcoelho/airflow-rust/commit/569bed464b53f1561d05660d1fe811edc924f7c2))
* **ui-i18n:** port the Airflow 3.4.0 translations and i18next resolver ([be7aab2](https://github.com/rodrigomcoelho/airflow-rust/commit/be7aab213345ec0ec29689c1dba602b454c55f7e))
* **ui-kit:** add the 3.4.0 filter bar and search bar ([#28](https://github.com/rodrigomcoelho/airflow-rust/issues/28)) ([73ba02c](https://github.com/rodrigomcoelho/airflow-rust/commit/73ba02cc8ffdfa1caaf959568564e38321d9c3ea))
* **ui-kit:** add the Airflow 3.4.0 DataTable ([#27](https://github.com/rodrigomcoelho/airflow-rust/issues/27)) ([96a2350](https://github.com/rodrigomcoelho/airflow-rust/commit/96a23506ccb4bc7df4cd0061d4bfbc49c75bedf6))
* **ui-kit:** add the Airflow 3.4.0 theme and cell primitives ([b62050d](https://github.com/rodrigomcoelho/airflow-rust/commit/b62050d8bf885f331a85c7f26409d7eda2cd1025))
* **ui-kit:** add the Airflow 3.4.0 theme and cell primitives ([#21](https://github.com/rodrigomcoelho/airflow-rust/issues/21)) ([2885ac7](https://github.com/rodrigomcoelho/airflow-rust/commit/2885ac7fe1c445978c51beade58b42c5e230bf8b))
* **ui-parity:** add the deterministic React/Rust parity harness ([#24](https://github.com/rodrigomcoelho/airflow-rust/issues/24)) ([c84a030](https://github.com/rodrigomcoelho/airflow-rust/commit/c84a0305f54525d7c0c50de4c130f1432491f4f6))
* **ui-plugins:** add the React plugin host and plugin surfaces ([#38](https://github.com/rodrigomcoelho/airflow-rust/issues/38)) ([b8af299](https://github.com/rodrigomcoelho/airflow-rust/commit/b8af299359f394a0dde18b6bfc69e6fe375d366f))
* **ui-pools:** port the Pools page end to end ([#32](https://github.com/rodrigomcoelho/airflow-rust/issues/32)) ([915be44](https://github.com/rodrigomcoelho/airflow-rust/commit/915be4473ba4d526e8565365cea9c922431f293a))
* **ui-shell:** add the 3.4.0 navigation shell, modals and error page ([#29](https://github.com/rodrigomcoelho/airflow-rust/issues/29)) ([8d34490](https://github.com/rodrigomcoelho/airflow-rust/commit/8d3449055e6fcdfb449cb0780e27f65f50e6cf7e))
* **ui-spine:** add the Dioxus app skeleton and rust UI mode ([#22](https://github.com/rodrigomcoelho/airflow-rust/issues/22)) ([ebeadc8](https://github.com/rodrigomcoelho/airflow-rust/commit/ebeadc89ec44b858381eb315b80006342f6361b2))
* **ui-widgets:** add the Airflow 3.4.0 task log viewer ([#35](https://github.com/rodrigomcoelho/airflow-rust/issues/35)) ([16c1527](https://github.com/rodrigomcoelho/airflow-rust/commit/16c15279028703943523f74fd791cf642776214d))
* **ui-widgets:** add the code viewer and GFM markdown widgets ([#33](https://github.com/rodrigomcoelho/airflow-rust/issues/33)) ([bb80ea2](https://github.com/rodrigomcoelho/airflow-rust/commit/bb80ea28ca67c6684a34e0187974ec6f1ebbe47f))
* **ui-widgets:** add the ELK graph engine and SVG renderer ([#26](https://github.com/rodrigomcoelho/airflow-rust/issues/26)) ([8c12b14](https://github.com/rodrigomcoelho/airflow-rust/commit/8c12b14098355f69468526cfdf6e832f04d7aff7))


### Bug Fixes

* **ui-kit:** finish the Chakra surface and overlay recipes ([d7d7a2b](https://github.com/rodrigomcoelho/airflow-rust/commit/d7d7a2bba3e0d581920532809dfcfe3766430acc))
* **ui-kit:** make component boxes independent of the global reset ([53aa561](https://github.com/rodrigomcoelho/airflow-rust/commit/53aa56172fd342114c946bef9661b6b32e64b3d8))


### Documentation

* add the Dioxus UI research ([c1ad029](https://github.com/rodrigomcoelho/airflow-rust/commit/c1ad0294967255f7535a95f72c576aa6463bb10c))
* drop tooling references from the UI plan ([c525b0c](https://github.com/rodrigomcoelho/airflow-rust/commit/c525b0ca7d5c3e69344dfdf25db1be821a96cdc7))
* record the Dioxus UI rewrite decisions ([05a44c6](https://github.com/rodrigomcoelho/airflow-rust/commit/05a44c6a63288acde02741604cb8c659987c3901))


### CI/CD

* cancel superseded pull request runs ([#31](https://github.com/rodrigomcoelho/airflow-rust/issues/31)) ([8a3c966](https://github.com/rodrigomcoelho/airflow-rust/commit/8a3c966747702ea2245e386e53ceec11564b8093))

## [0.1.1](https://github.com/rodrigomcoelho/airflow-rust/compare/v0.1.0...v0.1.1) (2026-12-04)


### Bug Fixes

* **api-server:** apply list query filters instead of ignoring them ([#16](https://github.com/rodrigomcoelho/airflow-rust/issues/16)) ([b1be123](https://github.com/rodrigomcoelho/airflow-rust/commit/b1be12307a987047b72f9df5d0cf755564861eb0))


### Documentation

* make the quick start work in bash, zsh and fish ([#13](https://github.com/rodrigomcoelho/airflow-rust/issues/13)) ([d869477](https://github.com/rodrigomcoelho/airflow-rust/commit/d86947735d86ea4dce69d83454af2a46ca9226bb))

## 0.1.0 (2026-12-04)


### Documentation

* clarify the release recovery steps ([ab65de0](https://github.com/rodrigomcoelho/airflow-rust/commit/ab65de019c9aed8c99263da592063ad7f7fd0d17))
* clarify which release steps publish images ([a2a6586](https://github.com/rodrigomcoelho/airflow-rust/commit/a2a658646a327eda9302eaa23b2850d19f33bcc5))
* document release-only image publishing ([749f5ff](https://github.com/rodrigomcoelho/airflow-rust/commit/749f5ffb6593fa8c2edefb86f801838cb22dc260))
* document the release process ([0925641](https://github.com/rodrigomcoelho/airflow-rust/commit/092564158114658e252925382eade9f011c09716))
* show how to test a release candidate with the release asset ([13e65ce](https://github.com/rodrigomcoelho/airflow-rust/commit/13e65ce34f2885555d87c4c3110f53cff6e5274f))


### CI/CD

* add a release flow with release candidates ([#10](https://github.com/rodrigomcoelho/airflow-rust/issues/10)) ([6a9683e](https://github.com/rodrigomcoelho/airflow-rust/commit/6a9683ea7ef488fbd22dae98e1ab835f00291b5e))
* add the release candidate workflow ([6aa2405](https://github.com/rodrigomcoelho/airflow-rust/commit/6aa240549803ce25d4b8184025e4e0924ceeec9f))
* document the digest-scoped promotion ([bdc11d5](https://github.com/rodrigomcoelho/airflow-rust/commit/bdc11d589740b837a6ded55b65d8bfd3a173dbd9))
* pin the gh repository for the release jobs ([9ccf903](https://github.com/rodrigomcoelho/airflow-rust/commit/9ccf9035b059173de87126f36eddddc5848fbd0d))
* promote release candidates on release ([03d4fe2](https://github.com/rodrigomcoelho/airflow-rust/commit/03d4fe21871c6391ff716af3a820182a27a96442))
* publish dev images only from main ([0178a36](https://github.com/rodrigomcoelho/airflow-rust/commit/0178a36ac4704f70557bcae2172a2c918fc2a340))
* publish images only from releases ([0fe5a52](https://github.com/rodrigomcoelho/airflow-rust/commit/0fe5a52da85b82c9d99da295293ff026b64a4d4e))
* publish images only from releases ([#12](https://github.com/rodrigomcoelho/airflow-rust/issues/12)) ([a624d76](https://github.com/rodrigomcoelho/airflow-rust/commit/a624d76ff26d22cf596133dc8f0e651f3b1b294b))
* serialize release candidates and releases ([6611b53](https://github.com/rodrigomcoelho/airflow-rust/commit/6611b533b14f58ffcac0602bcf31cc07ba082798))
