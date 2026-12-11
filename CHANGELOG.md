# Changelog

## [0.2.0](https://github.com/rodrigomcoelho/airflow-rust/compare/v0.1.1...v0.2.0) (2026-12-11)


### Features

* **ui-admin:** port the configs, plugins, providers and jobs pages ([#44](https://github.com/rodrigomcoelho/airflow-rust/issues/44)) ([a857ca1](https://github.com/rodrigomcoelho/airflow-rust/commit/a857ca152e8d4dd64f0ef3a704cce6fbb1fc109a))
* **ui-api:** freeze the UI contract and add the shared API layer ([8e4ea84](https://github.com/rodrigomcoelho/airflow-rust/commit/8e4ea848b25c64fcff90329cc1a1afeae3940236))
* **ui-api:** freeze the UI contract and add the shared API layer ([#19](https://github.com/rodrigomcoelho/airflow-rust/issues/19)) ([581c738](https://github.com/rodrigomcoelho/airflow-rust/commit/581c738d97ecbf5c0edd6df8d9e22c504e8f1a5e))
* **ui-assets:** port the Airflow 3.4.0 assets list ([#50](https://github.com/rodrigomcoelho/airflow-rust/issues/50)) ([9a77b73](https://github.com/rodrigomcoelho/airflow-rust/commit/9a77b737c16fda1d820f88012723e3503fcf5b4f))
* **ui-connections:** add the Airflow 3.4.0 connections page ([#42](https://github.com/rodrigomcoelho/airflow-rust/issues/42)) ([24741d8](https://github.com/rodrigomcoelho/airflow-rust/commit/24741d8f277a64be8284bd83a2629f709949eb2b))
* **ui-dag-code:** port the Dag code and versions tabs (RT-10) ([#67](https://github.com/rodrigomcoelho/airflow-rust/issues/67)) ([6ad1b9d](https://github.com/rodrigomcoelho/airflow-rust/commit/6ad1b9d4f4c18632a057bd409eec954739d1d8d7))
* **ui-dag:** port the Dag shell, overview, tasks and details tabs ([#52](https://github.com/rodrigomcoelho/airflow-rust/issues/52)) ([a312282](https://github.com/rodrigomcoelho/airflow-rust/commit/a312282218c1c30970d7611c3ee10cb3d026c4c8))
* **ui-dags:** port the Airflow 3.4.0 Dags list page ([#45](https://github.com/rodrigomcoelho/airflow-rust/issues/45)) ([9874bf5](https://github.com/rodrigomcoelho/airflow-rust/commit/9874bf52fec553de509ceb7dc29a59c05fe011b9))
* **ui-dashboard:** port the Airflow 3.4.0 Dashboard ([#47](https://github.com/rodrigomcoelho/airflow-rust/issues/47)) ([e63cfca](https://github.com/rodrigomcoelho/airflow-rust/commit/e63cfca10ae52eeb79cd710c2954c475f1448c04))
* **ui-data:** add the Dioxus query cache and native /ui/api data layer ([#30](https://github.com/rodrigomcoelho/airflow-rust/issues/30)) ([a30d85c](https://github.com/rodrigomcoelho/airflow-rust/commit/a30d85c8a542358a207f66fdaf0cd235c59cd5b7))
* **ui-detail:** add the shared Dag detail shell ([#46](https://github.com/rodrigomcoelho/airflow-rust/issues/46)) ([8f0cb4e](https://github.com/rodrigomcoelho/airflow-rust/commit/8f0cb4e58111c972d1950638270b0984f2e22127))
* **ui-events:** port the deadlines and events pages ([#51](https://github.com/rodrigomcoelho/airflow-rust/issues/51)) ([7e761e8](https://github.com/rodrigomcoelho/airflow-rust/commit/7e761e80cc5d7497939845b06ced28c2dfd2d5dd))
* **ui-forms:** add the schema-driven flexible form primitives ([#25](https://github.com/rodrigomcoelho/airflow-rust/issues/25)) ([3988d1f](https://github.com/rodrigomcoelho/airflow-rust/commit/3988d1fe2c1a97d53fc41c03e39b14c3a9965a8a))
* **ui-forms:** finish the shared forms kit (FND-17) ([#60](https://github.com/rodrigomcoelho/airflow-rust/issues/60)) ([0857e23](https://github.com/rodrigomcoelho/airflow-rust/commit/0857e23839ad2eb5cb5897f2ca388834385fc303))
* **ui-graph:** add the graph foundation unit ([#49](https://github.com/rodrigomcoelho/airflow-rust/issues/49)) ([9ac8816](https://github.com/rodrigomcoelho/airflow-rust/commit/9ac88160889ce276eecab94ac3792aa38d4606ba))
* **ui-grid:** add the Airflow 3.4.0 run x task grid ([#34](https://github.com/rodrigomcoelho/airflow-rust/issues/34)) ([569bed4](https://github.com/rodrigomcoelho/airflow-rust/commit/569bed464b53f1561d05660d1fe811edc924f7c2))
* **ui-i18n:** load plugin languages from languages.json ([#97](https://github.com/rodrigomcoelho/airflow-rust/issues/97)) ([6b3f27e](https://github.com/rodrigomcoelho/airflow-rust/commit/6b3f27e65c049835a9fccb3c943d54b4a5abc254))
* **ui-i18n:** port the Airflow 3.4.0 translations and i18next resolver ([be7aab2](https://github.com/rodrigomcoelho/airflow-rust/commit/be7aab213345ec0ec29689c1dba602b454c55f7e))
* **ui-kit:** add the 3.4.0 filter bar and search bar ([#28](https://github.com/rodrigomcoelho/airflow-rust/issues/28)) ([73ba02c](https://github.com/rodrigomcoelho/airflow-rust/commit/73ba02cc8ffdfa1caaf959568564e38321d9c3ea))
* **ui-kit:** add the Airflow 3.4.0 DataTable ([#27](https://github.com/rodrigomcoelho/airflow-rust/issues/27)) ([96a2350](https://github.com/rodrigomcoelho/airflow-rust/commit/96a23506ccb4bc7df4cd0061d4bfbc49c75bedf6))
* **ui-kit:** add the Airflow 3.4.0 theme and cell primitives ([b62050d](https://github.com/rodrigomcoelho/airflow-rust/commit/b62050d8bf885f331a85c7f26409d7eda2cd1025))
* **ui-kit:** add the Airflow 3.4.0 theme and cell primitives ([#21](https://github.com/rodrigomcoelho/airflow-rust/issues/21)) ([2885ac7](https://github.com/rodrigomcoelho/airflow-rust/commit/2885ac7fe1c445978c51beade58b42c5e230bf8b))
* **ui-parity:** add the deterministic React/Rust parity harness ([#24](https://github.com/rodrigomcoelho/airflow-rust/issues/24)) ([c84a030](https://github.com/rodrigomcoelho/airflow-rust/commit/c84a0305f54525d7c0c50de4c130f1432491f4f6))
* **ui-plugins:** add the React plugin host and plugin surfaces ([#38](https://github.com/rodrigomcoelho/airflow-rust/issues/38)) ([b8af299](https://github.com/rodrigomcoelho/airflow-rust/commit/b8af299359f394a0dde18b6bfc69e6fe375d366f))
* **ui-pools:** port the Pools page end to end ([#32](https://github.com/rodrigomcoelho/airflow-rust/issues/32)) ([915be44](https://github.com/rodrigomcoelho/airflow-rust/commit/915be4473ba4d526e8565365cea9c922431f293a))
* **ui-runs:** port the global Dag Runs and Task Instances lists ([#43](https://github.com/rodrigomcoelho/airflow-rust/issues/43)) ([a3596cc](https://github.com/rodrigomcoelho/airflow-rust/commit/a3596ccfd716f51545ba5eecb813243641002bdd))
* **ui-shell:** add the 3.4.0 navigation shell, modals and error page ([#29](https://github.com/rodrigomcoelho/airflow-rust/issues/29)) ([8d34490](https://github.com/rodrigomcoelho/airflow-rust/commit/8d3449055e6fcdfb449cb0780e27f65f50e6cf7e))
* **ui-spine:** add the Dioxus app skeleton and rust UI mode ([#22](https://github.com/rodrigomcoelho/airflow-rust/issues/22)) ([ebeadc8](https://github.com/rodrigomcoelho/airflow-rust/commit/ebeadc89ec44b858381eb315b80006342f6361b2))
* **ui-variables:** port the Variables page end to end ([#41](https://github.com/rodrigomcoelho/airflow-rust/issues/41)) ([f241e0d](https://github.com/rodrigomcoelho/airflow-rust/commit/f241e0d57de72f54220554138f01f7570de28543))
* **ui-widgets:** add the Airflow 3.4.0 task log viewer ([#35](https://github.com/rodrigomcoelho/airflow-rust/issues/35)) ([16c1527](https://github.com/rodrigomcoelho/airflow-rust/commit/16c15279028703943523f74fd791cf642776214d))
* **ui-widgets:** add the code viewer and GFM markdown widgets ([#33](https://github.com/rodrigomcoelho/airflow-rust/issues/33)) ([bb80ea2](https://github.com/rodrigomcoelho/airflow-rust/commit/bb80ea28ca67c6684a34e0187974ec6f1ebbe47f))
* **ui-widgets:** add the ELK graph engine and SVG renderer ([#26](https://github.com/rodrigomcoelho/airflow-rust/issues/26)) ([8c12b14](https://github.com/rodrigomcoelho/airflow-rust/commit/8c12b14098355f69468526cfdf6e832f04d7aff7))
* **ui-widgets:** add the Gantt timeline and SVG charts ([#37](https://github.com/rodrigomcoelho/airflow-rust/issues/37)) ([9f0c4cf](https://github.com/rodrigomcoelho/airflow-rust/commit/9f0c4cfc028e6fbd59714171224eece0a652476d))
* **ui:** add the asset detail page and state store (RT-23) ([#71](https://github.com/rodrigomcoelho/airflow-rust/issues/71)) ([8d2371f](https://github.com/rodrigomcoelho/airflow-rust/commit/8d2371f123f5b2e1f9361292b25cb13461702523))
* **ui:** close the shell, URL contract and fullstack foundation units ([#59](https://github.com/rodrigomcoelho/airflow-rust/issues/59)) ([ced6575](https://github.com/rodrigomcoelho/airflow-rust/commit/ced65759a833b435cdb45703b057de1f20582fe2))
* **ui:** own the Dag family shell, overview, tasks and details routes ([#82](https://github.com/rodrigomcoelho/airflow-rust/issues/82)) ([3e41d50](https://github.com/rodrigomcoelho/airflow-rust/commit/3e41d50fa1754be83bafc4121a0027ee6f21a3cd))
* **ui:** own the mapped task instance routes (RT-19) ([#85](https://github.com/rodrigomcoelho/airflow-rust/issues/85)) ([32f6543](https://github.com/rodrigomcoelho/airflow-rust/commit/32f654324bfdd862aa62e865135e54d03bd8d705))
* **ui:** port the asset, task and task group plugin tabs ([#102](https://github.com/rodrigomcoelho/airflow-rust/issues/102)) ([71c6324](https://github.com/rodrigomcoelho/airflow-rust/commit/71c63244e5174f15c182209b8729f129d53d75a5))
* **ui:** port the catch-all error page (RT-34) ([#61](https://github.com/rodrigomcoelho/airflow-rust/issues/61)) ([fc12cec](https://github.com/rodrigomcoelho/airflow-rust/commit/fc12cec916e2143374fa889c96efbcb644f711e7))
* **ui:** port the Dag backfills tab and detail (RT-09) ([#68](https://github.com/rodrigomcoelho/airflow-rust/issues/68)) ([d8e567f](https://github.com/rodrigomcoelho/airflow-rust/commit/d8e567feeba5dfa060c1c0b93a3a6185da202f69))
* **ui:** port the Dag bundles list and detail pages ([#63](https://github.com/rodrigomcoelho/airflow-rust/issues/63)) ([6133107](https://github.com/rodrigomcoelho/airflow-rust/commit/613310726a2832764bccd708fabe4b6eea271e4e))
* **ui:** port the Dag calendar tab (RT-08) ([#72](https://github.com/rodrigomcoelho/airflow-rust/issues/72)) ([4b5d1ac](https://github.com/rodrigomcoelho/airflow-rust/commit/4b5d1accadf87b35e4b26cd035a91ad42cbecff7))
* **ui:** port the Dag Events tab ([#99](https://github.com/rodrigomcoelho/airflow-rust/issues/99)) ([0922c15](https://github.com/rodrigomcoelho/airflow-rust/commit/0922c15da1aa28aeffadab313cb64d70b324008b))
* **ui:** port the Dag run detail family (RT-12) ([#66](https://github.com/rodrigomcoelho/airflow-rust/issues/66)) ([ba8a76b](https://github.com/rodrigomcoelho/airflow-rust/commit/ba8a76b24e3e25ab7e4fa4ba2b6affffdb52a8f5))
* **ui:** port the Dag Runs and Events tabs ([#96](https://github.com/rodrigomcoelho/airflow-rust/issues/96)) ([4ba37c5](https://github.com/rodrigomcoelho/airflow-rust/commit/4ba37c564b99f2c817f38633e0d5ff52191f7935))
* **ui:** port the global XCom list page (RT-30) ([#87](https://github.com/rodrigomcoelho/airflow-rust/issues/87)) ([e5132cd](https://github.com/rodrigomcoelho/airflow-rust/commit/e5132cdec10e1a9276c28a26fa3c5392613c22e5))
* **ui:** port the mapped task instances page (RT-19) ([#91](https://github.com/rodrigomcoelho/airflow-rust/issues/91)) ([779dbd9](https://github.com/rodrigomcoelho/airflow-rust/commit/779dbd94b6f1d533bb43bae99ff9d860fd56f1a3))
* **ui:** port the mapped task-instance tabs and the task instance plugin tabs ([#101](https://github.com/rodrigomcoelho/airflow-rust/issues/101)) ([f453152](https://github.com/rodrigomcoelho/airflow-rust/commit/f4531525b61901106e9f30747f64967bf7a18124))
* **ui:** port the required actions page (RT-31) ([#65](https://github.com/rodrigomcoelho/airflow-rust/issues/65)) ([bfded19](https://github.com/rodrigomcoelho/airflow-rust/commit/bfded19ca7187f6fd1b8e3b8ed5e7970836f2409))
* **ui:** port the run Events and Code tabs ([#98](https://github.com/rodrigomcoelho/airflow-rust/issues/98)) ([08f79f3](https://github.com/rodrigomcoelho/airflow-rust/commit/08f79f3e99293e28dbda19c79cca5b5e79c107d7))
* **ui:** port the settings and security pages (RT-32) ([#62](https://github.com/rodrigomcoelho/airflow-rust/issues/62)) ([9cc799f](https://github.com/rodrigomcoelho/airflow-rust/commit/9cc799fb7b1e4f83bd93c03dfef633c2e832854d))
* **ui:** port the Task and Task Group pages (RT-21) ([#75](https://github.com/rodrigomcoelho/airflow-rust/issues/75)) ([00e2099](https://github.com/rodrigomcoelho/airflow-rust/commit/00e2099de82d718b04aadf546ce3f6228ce601e6))
* **ui:** port the task and task group tabs ([#95](https://github.com/rodrigomcoelho/airflow-rust/issues/95)) ([c486bc5](https://github.com/rodrigomcoelho/airflow-rust/commit/c486bc5d5938760af884cd6f306017570846ab45))
* **ui:** port the task group in a run (RT-20) ([#81](https://github.com/rodrigomcoelho/airflow-rust/issues/81)) ([0f41dfa](https://github.com/rodrigomcoelho/airflow-rust/commit/0f41dfab940b58b21be3a0291f2cf134649b56ea))
* **ui:** port the task instance Events, Code and Task Instances tabs ([#100](https://github.com/rodrigomcoelho/airflow-rust/issues/100)) ([a69ae90](https://github.com/rodrigomcoelho/airflow-rust/commit/a69ae902a546732d545ba09996c0b30aa313b5a8))
* **ui:** port the task instance logs tab (RT-14) ([#77](https://github.com/rodrigomcoelho/airflow-rust/issues/77)) ([693741e](https://github.com/rodrigomcoelho/airflow-rust/commit/693741e4a51ffaff75eb9824abef5e8455b5f111))
* **ui:** port the task instance shell, header and details tab ([#64](https://github.com/rodrigomcoelho/airflow-rust/issues/64)) ([fbd2689](https://github.com/rodrigomcoelho/airflow-rust/commit/fbd26898f4a4204cbf0489b29c7d685ff7876173))
* **ui:** port the task instance XCom, state store and remaining tabs (RT-16..RT-18) ([#86](https://github.com/rodrigomcoelho/airflow-rust/issues/86)) ([27a024d](https://github.com/rodrigomcoelho/airflow-rust/commit/27a024d12551aa521446d1b0d82354e936b59730))
* **ui:** render plugin pages at /plugin/:page/* ([#70](https://github.com/rodrigomcoelho/airflow-rust/issues/70)) ([abe633a](https://github.com/rodrigomcoelho/airflow-rust/commit/abe633a0aaebdc0db24b6baef4efbcc32140f063))
* **ui:** render the Dag and run plugin tabs in Dioxus ([#90](https://github.com/rodrigomcoelho/airflow-rust/issues/90)) ([07172ad](https://github.com/rodrigomcoelho/airflow-rust/commit/07172adf50b6bc4fbfab0a108791ab675fdc1c7f))


### Bug Fixes

* make the workspace pass rustfmt and clippy -D warnings ([#54](https://github.com/rodrigomcoelho/airflow-rust/issues/54)) ([b295385](https://github.com/rodrigomcoelho/airflow-rust/commit/b295385ccbb69d88e37e408cccdebb199efe0baf))
* **ui-kit:** finish the Chakra surface and overlay recipes ([d7d7a2b](https://github.com/rodrigomcoelho/airflow-rust/commit/d7d7a2bba3e0d581920532809dfcfe3766430acc))
* **ui-kit:** make component boxes independent of the global reset ([53aa561](https://github.com/rodrigomcoelho/airflow-rust/commit/53aa56172fd342114c946bef9661b6b32e64b3d8))
* **ui-parity:** pin the RT-11 details label column in both captures ([#92](https://github.com/rodrigomcoelho/airflow-rust/issues/92)) ([5b3ccbd](https://github.com/rodrigomcoelho/airflow-rust/commit/5b3ccbd766c4672ff7b7c8cafc52eec08900f17c))
* **ui:** add the Dag header actions and the run-type legend button ([#74](https://github.com/rodrigomcoelho/airflow-rust/issues/74)) ([532064a](https://github.com/rodrigomcoelho/airflow-rust/commit/532064abd60c468aa5a1758589b5290c434624de))
* **ui:** align the shared detail shell and grid with the reference ([#69](https://github.com/rodrigomcoelho/airflow-rust/issues/69)) ([ef6c586](https://github.com/rodrigomcoelho/airflow-rust/commit/ef6c58644096cb814eff3f6fe01bf31038b8ab8d))
* **ui:** align the shared detail shell crumbs, toolbar and icons ([#80](https://github.com/rodrigomcoelho/airflow-rust/issues/80)) ([0de19bc](https://github.com/rodrigomcoelho/airflow-rust/commit/0de19bc127b32cb72f3eb38ab332ade6ec10063c))
* **ui:** match the shared detail shell geometry to the reference ([#76](https://github.com/rodrigomcoelho/airflow-rust/issues/76)) ([abefd65](https://github.com/rodrigomcoelho/airflow-rust/commit/abefd6562728dacb60ddb7ec234a131a9c8d71df))
* **ui:** match the shared icon glyphs to the reference ([#83](https://github.com/rodrigomcoelho/airflow-rust/issues/83)) ([b95963a](https://github.com/rodrigomcoelho/airflow-rust/commit/b95963a6276e72a2cfe7eb419009ef21de05aa75))
* **ui:** polish the detail shell header, crumbs and group cells ([#79](https://github.com/rodrigomcoelho/airflow-rust/issues/79)) ([ea69321](https://github.com/rodrigomcoelho/airflow-rust/commit/ea69321e2847b03442c59b80131b95cbc74e9b7f))
* **ui:** render the grid duration ticks as block text ([#73](https://github.com/rodrigomcoelho/airflow-rust/issues/73)) ([8947634](https://github.com/rodrigomcoelho/airflow-rust/commit/894763486059bc98df4e8d91deb47a9f5ed2e7ff))
* **ui:** wait for a stable layout before each parity capture ([#88](https://github.com/rodrigomcoelho/airflow-rust/issues/88)) ([fd5319b](https://github.com/rodrigomcoelho/airflow-rust/commit/fd5319bc8a4c12a3b921f87c281298f0bd90a778))


### Refactors

* **ui:** expose the scoped tables and the CodeTab for detail tabs ([#94](https://github.com/rodrigomcoelho/airflow-rust/issues/94)) ([6b668d3](https://github.com/rodrigomcoelho/airflow-rust/commit/6b668d30237ae71e74a025ef8da350858d76e6d5))
* **ui:** make shared page registration merge-friendly ([#53](https://github.com/rodrigomcoelho/airflow-rust/issues/53)) ([92024fc](https://github.com/rodrigomcoelho/airflow-rust/commit/92024fc15dcb10ce049abdc4f4952e18f09c4020))


### Documentation

* add the Dioxus UI research ([c1ad029](https://github.com/rodrigomcoelho/airflow-rust/commit/c1ad0294967255f7535a95f72c576aa6463bb10c))
* drop tooling references from the UI plan ([c525b0c](https://github.com/rodrigomcoelho/airflow-rust/commit/c525b0ca7d5c3e69344dfdf25db1be821a96cdc7))
* **map:** reconcile the UI foundation units with the code ([#89](https://github.com/rodrigomcoelho/airflow-rust/issues/89)) ([bd364ae](https://github.com/rodrigomcoelho/airflow-rust/commit/bd364ae9f0c09c9c619d6ad6d887dbc6195f1f67))
* record the Dioxus UI rewrite decisions ([05a44c6](https://github.com/rodrigomcoelho/airflow-rust/commit/05a44c6a63288acde02741604cb8c659987c3901))


### CI/CD

* build the image once per push and persist the UI build cache ([#56](https://github.com/rodrigomcoelho/airflow-rust/issues/56)) ([76bcbd1](https://github.com/rodrigomcoelho/airflow-rust/commit/76bcbd1896d1e00573949904f54839feb4501685))
* cancel superseded pull request runs ([#31](https://github.com/rodrigomcoelho/airflow-rust/issues/31)) ([8a3c966](https://github.com/rodrigomcoelho/airflow-rust/commit/8a3c966747702ea2245e386e53ceec11564b8093))
* compile the UI and the server in parallel, skip wasm-opt and shard route parity on pull requests ([#57](https://github.com/rodrigomcoelho/airflow-rust/issues/57)) ([1f07964](https://github.com/rodrigomcoelho/airflow-rust/commit/1f07964e747f679342a6b8bd20133107d8341d81))
* enforce rustfmt and clippy in CI ([#55](https://github.com/rodrigomcoelho/airflow-rust/issues/55)) ([7ee36e3](https://github.com/rodrigomcoelho/airflow-rust/commit/7ee36e3d27a2a25994a63dad2e72d184d5f25bd5))
* retry the artifact download of the test jobs ([#78](https://github.com/rodrigomcoelho/airflow-rust/issues/78)) ([0d59978](https://github.com/rodrigomcoelho/airflow-rust/commit/0d59978a9ef785e97f5d4a84c712ac973b2be473))
* speed up pull request image builds with cargo-chef and a registry cache ([#48](https://github.com/rodrigomcoelho/airflow-rust/issues/48)) ([fb39395](https://github.com/rodrigomcoelho/airflow-rust/commit/fb39395ca54ec147a4b82019a589bc29522afb53))


### Dependencies

* release 0.2.0 ([#20](https://github.com/rodrigomcoelho/airflow-rust/issues/20)) ([34668e8](https://github.com/rodrigomcoelho/airflow-rust/commit/34668e8f9af6280db367851d82d18eeefcad6582))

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
