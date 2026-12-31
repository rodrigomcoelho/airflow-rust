# Changelog

## [0.3.4](https://github.com/rodrigomcoelho/airflow-rust/compare/v0.3.3...v0.3.4) (2026-12-31)


### Bug Fixes

* record the bundle version so runs execute the code they were created with ([#461](https://github.com/rodrigomcoelho/airflow-rust/issues/461)) ([0be3fdc](https://github.com/rodrigomcoelho/airflow-rust/commit/0be3fdc127f098e4b00c6a6a30bd236c8cabb533))
* remove stale bundle version checkouts like Airflow 3.4.1 ([#462](https://github.com/rodrigomcoelho/airflow-rust/issues/462)) ([ac3af05](https://github.com/rodrigomcoelho/airflow-rust/commit/ac3af054a5b4b1b13c716685bee50fe1f9306d87))


### Performance Improvements

* **dagproc:** parse every file under one shared warm parent ([#488](https://github.com/rodrigomcoelho/airflow-rust/issues/488)) ([0a409f2](https://github.com/rodrigomcoelho/airflow-rust/commit/0a409f2bb2ae052dbf3437330f6a598e6b735ec4))


### Documentation

* add the upgrade notes for 0.3.3 ([#491](https://github.com/rodrigomcoelho/airflow-rust/issues/491)) ([b1a8668](https://github.com/rodrigomcoelho/airflow-rust/commit/b1a8668f5b953947359d196736a8938ff11106af))
* name the latest release in the READMEs and let the release update it ([#490](https://github.com/rodrigomcoelho/airflow-rust/issues/490)) ([4aa3f8f](https://github.com/rodrigomcoelho/airflow-rust/commit/4aa3f8fd982e457e72e4f894dbb60ae19f7aef5d))


### CI/CD

* build the git bundle step's image from the registry cache, without the UI ([#502](https://github.com/rodrigomcoelho/airflow-rust/issues/502)) ([d017045](https://github.com/rodrigomcoelho/airflow-rust/commit/d017045cdcb7c24be5244350c31e3cde69e880a5))


### Dependencies

* port the 0.3.2 release files to main ([#489](https://github.com/rodrigomcoelho/airflow-rust/issues/489)) ([8df1d06](https://github.com/rodrigomcoelho/airflow-rust/commit/8df1d06dcc16edb68fcc63f99f9fc735e88c5fd7))
* port the 0.3.3 release files to main ([#505](https://github.com/rodrigomcoelho/airflow-rust/issues/505)) ([9c4728d](https://github.com/rodrigomcoelho/airflow-rust/commit/9c4728d23ab74c983f8006ef64ddd8e2a4bab290))

## [0.3.3](https://github.com/rodrigomcoelho/airflow-rust/compare/v0.3.2...v0.3.3) (2026-12-31)


### Bug Fixes

* record the bundle version so runs execute the code they were created with ([#461](https://github.com/rodrigomcoelho/airflow-rust/issues/461)) ([#495](https://github.com/rodrigomcoelho/airflow-rust/issues/495)) ([8dad674](https://github.com/rodrigomcoelho/airflow-rust/commit/8dad674efd1e9917bdc2f94307c72fb268912e47))
* remove stale bundle version checkouts like Airflow 3.4.1 ([#462](https://github.com/rodrigomcoelho/airflow-rust/issues/462)) ([#496](https://github.com/rodrigomcoelho/airflow-rust/issues/496)) ([4e55bcc](https://github.com/rodrigomcoelho/airflow-rust/commit/4e55bccc31520501a34862ef154dad7cbe032714))


### Performance Improvements

* **dagproc:** parse every file under one shared warm parent ([#488](https://github.com/rodrigomcoelho/airflow-rust/issues/488)) ([#493](https://github.com/rodrigomcoelho/airflow-rust/issues/493)) ([97e6f60](https://github.com/rodrigomcoelho/airflow-rust/commit/97e6f60c4a91dbb07bb94aa41e17ad7dde7cc5dd))


### Documentation

* add the upgrade notes for 0.3.3 ([#491](https://github.com/rodrigomcoelho/airflow-rust/issues/491)) ([#497](https://github.com/rodrigomcoelho/airflow-rust/issues/497)) ([9d9982d](https://github.com/rodrigomcoelho/airflow-rust/commit/9d9982d6b99f4a256e4cfa5754b5f59c14aa8797))
* name the latest release in the READMEs and let the release update it ([#490](https://github.com/rodrigomcoelho/airflow-rust/issues/490)) ([#492](https://github.com/rodrigomcoelho/airflow-rust/issues/492)) ([bf3f90a](https://github.com/rodrigomcoelho/airflow-rust/commit/bf3f90a31932277156932fb449057ea4675f784f))


### CI/CD

* build the git bundle step's image from the registry cache, without the UI ([#502](https://github.com/rodrigomcoelho/airflow-rust/issues/502)) ([#504](https://github.com/rodrigomcoelho/airflow-rust/issues/504)) ([87975c2](https://github.com/rodrigomcoelho/airflow-rust/commit/87975c2199fcfec0b114bfce1b1b67f94e2287a3))

## [0.3.2](https://github.com/rodrigomcoelho/airflow-rust/compare/v0.3.1...v0.3.2) (2026-12-30)


### Bug Fixes

* answer 500 instead of panicking for a calendar dag run without a date ([#456](https://github.com/rodrigomcoelho/airflow-rust/issues/456)) ([fed84a9](https://github.com/rodrigomcoelho/airflow-rust/commit/fed84a9d2b7888be088fc0514b328c284f3e57f3))
* **api:** accept request bodies over 1 MiB on the native write routes ([#475](https://github.com/rodrigomcoelho/airflow-rust/issues/475)) ([0889192](https://github.com/rodrigomcoelho/airflow-rust/commit/08891920cc8583f608cbc638616b2fde277c862a))
* **api:** keep the Dag team cache of the action log within a fixed size ([#471](https://github.com/rodrigomcoelho/airflow-rust/issues/471)) ([e452cca](https://github.com/rodrigomcoelho/airflow-rust/commit/e452cca3a4003b15a6e8d5d68cb2558e2376379f))
* **cli:** create a user and its role in one transaction ([#468](https://github.com/rodrigomcoelho/airflow-rust/issues/468)) ([898bd53](https://github.com/rodrigomcoelho/airflow-rust/commit/898bd537a5a9c685a50df208d571f6ff7fd0540c))
* **dags:** bound the one-shot Python children in number and in time ([#469](https://github.com/rodrigomcoelho/airflow-rust/issues/469)) ([b993e61](https://github.com/rodrigomcoelho/airflow-rust/commit/b993e6147fddad739daa5f5b81e580b36969166d))
* **db:** read the health check thresholds from the configuration ([#449](https://github.com/rodrigomcoelho/airflow-rust/issues/449)) ([1bdb14c](https://github.com/rodrigomcoelho/airflow-rust/commit/1bdb14c6e33683075ba5255ed9253360b4481868))
* delete the import errors of files that are gone ([#477](https://github.com/rodrigomcoelho/airflow-rust/issues/477)) ([9a538d0](https://github.com/rodrigomcoelho/airflow-rust/commit/9a538d07105a931899866ec7d1149a7861fcf232))
* escape DEL in the Dag hash like Python's ensure_ascii ([#463](https://github.com/rodrigomcoelho/airflow-rust/issues/463)) ([3e485bf](https://github.com/rodrigomcoelho/airflow-rust/commit/3e485bf834e36fae86a54c475985c1a5e3b8bf3b))
* **execution:** read the runs that consumed asset events in one query ([#445](https://github.com/rodrigomcoelho/airflow-rust/issues/445)) ([5d1ba64](https://github.com/rodrigomcoelho/airflow-rust/commit/5d1ba64f92af8e4dff11713a737f8132aa02b495))
* **execution:** refuse an unreadable asset-events limit or ascending with 422 ([#444](https://github.com/rodrigomcoelho/airflow-rust/issues/444)) ([16ba8c4](https://github.com/rodrigomcoelho/airflow-rust/commit/16ba8c44f107aafd872d2dc05080c97ec89f3a18))
* **execution:** refuse XCom reads of a task in a top-level loop region ([#446](https://github.com/rodrigomcoelho/airflow-rust/issues/446)) ([3129924](https://github.com/rodrigomcoelho/airflow-rust/commit/3129924d0e15bb711c07c501b9372838d30eb633))
* fail instead of returning an empty extra when it cannot be decrypted ([#472](https://github.com/rodrigomcoelho/airflow-rust/issues/472)) ([96cf782](https://github.com/rodrigomcoelho/airflow-rust/commit/96cf782f0133b9913fe9e65f19ac8cf7aa277c41))
* **image:** build the React plugin host the UI imports ([#453](https://github.com/rodrigomcoelho/airflow-rust/issues/453)) ([15a38fa](https://github.com/rodrigomcoelho/airflow-rust/commit/15a38fa8754a07b34dc55b24fccc0d2255995b01))
* keep the triggerer running through a transient database error ([#470](https://github.com/rodrigomcoelho/airflow-rust/issues/470)) ([934b18a](https://github.com/rodrigomcoelho/airflow-rust/commit/934b18a68efadafe63ea6e9f5dd45f6738fb5b61))
* parse the date filters of the Jobs page ([#467](https://github.com/rodrigomcoelho/airflow-rust/issues/467)) ([3cb45ac](https://github.com/rodrigomcoelho/airflow-rust/commit/3cb45acedd5ab8a212d65e4c65c21081ca10eeae))
* proxy a backfill with an unported executor_config instead of answering 500 ([#464](https://github.com/rodrigomcoelho/airflow-rust/issues/464)) ([a11582e](https://github.com/rodrigomcoelho/airflow-rust/commit/a11582e2a233dead5c9eb70d93779686fd80bb3b))
* read compressed serialized Dags in clear, run lookup and UI views ([#454](https://github.com/rodrigomcoelho/airflow-rust/issues/454)) ([2dfbddd](https://github.com/rodrigomcoelho/airflow-rust/commit/2dfbddda23e474d7bec1efbb504079074794a1cb))
* read compressed serialized Dags when triggering and reading tasks ([#447](https://github.com/rodrigomcoelho/airflow-rust/issues/447)) ([e2502d7](https://github.com/rodrigomcoelho/airflow-rust/commit/e2502d7a95305f55a82263a1f125bf1ea9e3713e))
* read the page limits of connections and variables from the configuration ([#473](https://github.com/rodrigomcoelho/airflow-rust/issues/473)) ([72ecb41](https://github.com/rodrigomcoelho/airflow-rust/commit/72ecb416ec09a9143baf656530ab866e80d3f29b))
* release the transaction before reading a clear dry run ([#466](https://github.com/rodrigomcoelho/airflow-rust/issues/466)) ([08d727c](https://github.com/rodrigomcoelho/airflow-rust/commit/08d727cc7001bedd23ac877cde0bcd1acfd686f7))
* **scheduler:** apply fail_fast to the failures the scheduler finds ([#479](https://github.com/rodrigomcoelho/airflow-rust/issues/479)) ([9d73d6b](https://github.com/rodrigomcoelho/airflow-rust/commit/9d73d6b8c8eb4c5b36c3fde0de0170e7ad748b1e))
* **scheduler:** count finished tasks as events, so the loop does not sleep on them ([#457](https://github.com/rodrigomcoelho/airflow-rust/issues/457)) ([c4edf85](https://github.com/rodrigomcoelho/airflow-rust/commit/c4edf85e17519f67af0f719df16fc35e0e0c74af))
* **scheduler:** finish the pass in hand before stopping ([#443](https://github.com/rodrigomcoelho/airflow-rust/issues/443)) ([4bd1b1c](https://github.com/rodrigomcoelho/airflow-rust/commit/4bd1b1c6a230e0c1cd4d0585253f5dbcb6a54703))
* **scheduler:** publish a batch over one broker connection ([#448](https://github.com/rodrigomcoelho/airflow-rust/issues/448)) ([85a096b](https://github.com/rodrigomcoelho/airflow-rust/commit/85a096be08e08c60125e6a3e23c431b34bd1bff1))
* **scheduler:** retry transient database errors and tolerate a failed heartbeat ([#440](https://github.com/rodrigomcoelho/airflow-rust/issues/440)) ([cd5fba3](https://github.com/rodrigomcoelho/airflow-rust/commit/cd5fba311776130e5ee49b929931d85d6a82582a))
* **scheduler:** size the Dag cache from [scheduler] dag_cache_size ([#439](https://github.com/rodrigomcoelho/airflow-rust/issues/439)) ([acc71f8](https://github.com/rodrigomcoelho/airflow-rust/commit/acc71f85d8c5679b9cbf1ae423f50d13b0069284))
* send unported clear and state patch requests to the reference ([#459](https://github.com/rodrigomcoelho/airflow-rust/issues/459)) ([4443066](https://github.com/rodrigomcoelho/airflow-rust/commit/44430660f8ebbc8ad3d38b29e591f7203caac496))
* stop forcing trace sampling when a state change clears downstream tasks ([#480](https://github.com/rodrigomcoelho/airflow-rust/issues/480)) ([6605f97](https://github.com/rodrigomcoelho/airflow-rust/commit/6605f97c6f7d89fcb8a962ff5773e69abbbfb644))
* **worker:** bound broker connections and mask the broker password ([#441](https://github.com/rodrigomcoelho/airflow-rust/issues/441)) ([8b3529b](https://github.com/rodrigomcoelho/airflow-rust/commit/8b3529be15ac0263f29ae7b03fc1738e91c127b9))
* **worker:** honour [celery] worker_concurrency and celery worker -c ([#478](https://github.com/rodrigomcoelho/airflow-rust/issues/478)) ([3fdb06f](https://github.com/rodrigomcoelho/airflow-rust/commit/3fdb06fbec54c1364302e6f66f360f7239c67ce7))
* **worker:** reuse the Execution API client across tasks ([#442](https://github.com/rodrigomcoelho/airflow-rust/issues/442)) ([dcf14de](https://github.com/rodrigomcoelho/airflow-rust/commit/dcf14de4912e8faf4935010e64891d057e997f51))


### Performance Improvements

* **api:** count dashboard states without an order 3.4.1 does not have ([#458](https://github.com/rodrigomcoelho/airflow-rust/issues/458)) ([2d849eb](https://github.com/rodrigomcoelho/airflow-rust/commit/2d849eb552f87bbb0ea98990a6bca1dd977d4b6e))
* **api:** read each Dag version once per task instance list ([#476](https://github.com/rodrigomcoelho/airflow-rust/issues/476)) ([18f73f7](https://github.com/rodrigomcoelho/airflow-rust/commit/18f73f7b35c49da083c6c3c4a69b67832997ebef))
* **dagproc:** do not walk the bundle again for every slice of a load ([#437](https://github.com/rodrigomcoelho/airflow-rust/issues/437)) ([cc3ac7b](https://github.com/rodrigomcoelho/airflow-rust/commit/cc3ac7b3b435317cb3cd630fcab8378f060d4bd5))
* **dagproc:** look for duplicate dag ids with one query per file ([#474](https://github.com/rodrigomcoelho/airflow-rust/issues/474)) ([3008669](https://github.com/rodrigomcoelho/airflow-rust/commit/300866946527b6525faa091ec893b17deb7eac93))


### Documentation

* add the upgrade notes for 0.3.2 ([#484](https://github.com/rodrigomcoelho/airflow-rust/issues/484)) ([79b98cd](https://github.com/rodrigomcoelho/airflow-rust/commit/79b98cda4686f99f984bdd299a9d23957525df06))
* remove the unused glossary and two superseded research notes ([#455](https://github.com/rodrigomcoelho/airflow-rust/issues/455)) ([adce451](https://github.com/rodrigomcoelho/airflow-rust/commit/adce451642753f310d87c0dff70bad60518800ea))


### CI/CD

* balance the parity groups by step duration ([#482](https://github.com/rodrigomcoelho/airflow-rust/issues/482)) ([c7b76c1](https://github.com/rodrigomcoelho/airflow-rust/commit/c7b76c1f0b8e0e0394f7b0fcb483c4ac4ae0b9b6))
* check upgrade and rollback of a release candidate ([#481](https://github.com/rodrigomcoelho/airflow-rust/issues/481)) ([f5530f6](https://github.com/rodrigomcoelho/airflow-rust/commit/f5530f6c8518df64f941087d56c44586cc66e024))
* cut releases from a release branch and soak the candidate in CI ([#460](https://github.com/rodrigomcoelho/airflow-rust/issues/460)) ([c181bea](https://github.com/rodrigomcoelho/airflow-rust/commit/c181beac6060fc56a5571ce1cbd9eb6e96f0a98b))

## [0.3.1](https://github.com/rodrigomcoelho/airflow-rust/compare/v0.3.0...v0.3.1) (2026-12-29)


### Bug Fixes

* **api:** check the current state when clearing and deleting runs ([#409](https://github.com/rodrigomcoelho/airflow-rust/issues/409)) ([5451a1e](https://github.com/rodrigomcoelho/airflow-rust/commit/5451a1e0f5677d806ec6125a7c6ced8ae4e10e9b))
* **api:** keep the Python api-server child on loopback ([#414](https://github.com/rodrigomcoelho/airflow-rust/issues/414)) ([bdd2865](https://github.com/rodrigomcoelho/airflow-rust/commit/bdd2865aa8e9a5a0880ed1aac0ccba3252f3dfe8))
* **api:** run each bulk request in one transaction ([#417](https://github.com/rodrigomcoelho/airflow-rust/issues/417)) ([2866145](https://github.com/rodrigomcoelho/airflow-rust/commit/286614517b651c9234999385e92b78ab56190742))
* **api:** stream proxied answers and bound how long the child may stay silent ([#415](https://github.com/rodrigomcoelho/airflow-rust/issues/415)) ([46f16fa](https://github.com/rodrigomcoelho/airflow-rust/commit/46f16fa16f70ebcb1d9c6af94984914cc1351d0e))
* **api:** supervise the Python api-server child ([#416](https://github.com/rodrigomcoelho/airflow-rust/issues/416)) ([f3622e1](https://github.com/rodrigomcoelho/airflow-rust/commit/f3622e105c08763d7d07a69793f7d7534d336e88))
* **api:** validate conf against the Dag params when creating a run ([#425](https://github.com/rodrigomcoelho/airflow-rust/issues/425)) ([eba771c](https://github.com/rodrigomcoelho/airflow-rust/commit/eba771cf32d8b572bc98b1ed55b452b666be16f6))
* **compose:** drain running tasks before up replaces the api-server ([#407](https://github.com/rodrigomcoelho/airflow-rust/issues/407)) ([c407905](https://github.com/rodrigomcoelho/airflow-rust/commit/c4079056eafb3005616625d8ea86ffda17ab6c4c))
* **dagproc:** remove the workdirs of ended dag processors ([#426](https://github.com/rodrigomcoelho/airflow-rust/issues/426)) ([510793a](https://github.com/rodrigomcoelho/airflow-rust/commit/510793ab319427636144d6d9aaed3f1e80238740))
* **scheduler:** call the Dag run listener hooks ([#406](https://github.com/rodrigomcoelho/airflow-rust/issues/406)) ([36710a0](https://github.com/rodrigomcoelho/airflow-rust/commit/36710a0bf02f47753303bbd5a329c68a058556a5))
* **scheduler:** create scheduled runs for plugin timetables ([#405](https://github.com/rodrigomcoelho/airflow-rust/issues/405)) ([7c45cc1](https://github.com/rodrigomcoelho/airflow-rust/commit/7c45cc16c7507d9f8eced536d067c9725eb22266))
* **scheduler:** log heartbeat timeouts and leave a dead scheduler job without an end date ([#413](https://github.com/rodrigomcoelho/airflow-rust/issues/413)) ([ff66da5](https://github.com/rodrigomcoelho/airflow-rust/commit/ff66da5584ec99239fa633812f246502da8b7816))
* **scheduler:** start queued runs one scheduler at a time and log state changes atomically ([#410](https://github.com/rodrigomcoelho/airflow-rust/issues/410)) ([0dbafaa](https://github.com/rodrigomcoelho/airflow-rust/commit/0dbafaac5af0cf793f4f90c0cccc841046b806d1))
* **triggerer:** bound the runner queue and stop waiting on logs between events ([#419](https://github.com/rodrigomcoelho/airflow-rust/issues/419)) ([abd0e38](https://github.com/rodrigomcoelho/airflow-rust/commit/abd0e3898c337284d19aaa3458ffcb48ad0bc420))
* **ui:** answer 409 when a variable import meets a concurrent insert ([#431](https://github.com/rodrigomcoelho/airflow-rust/issues/431)) ([524b85e](https://github.com/rodrigomcoelho/airflow-rust/commit/524b85e2e099dc1a150dfb1dc2617d99e55ebaf3))
* **worker:** finish state reports on cold shutdown and survive a slot panic ([#404](https://github.com/rodrigomcoelho/airflow-rust/issues/404)) ([37e53b7](https://github.com/rodrigomcoelho/airflow-rust/commit/37e53b7b0367b1488fb00a521abdaaf82ed03bb1))
* **worker:** keep zygote rotation from orphaning a fork request in flight ([#430](https://github.com/rodrigomcoelho/airflow-rust/issues/430)) ([60e31e5](https://github.com/rodrigomcoelho/airflow-rust/commit/60e31e5efcb99fb08cb10de9ea1c2ea4338fbf84))


### Performance Improvements

* **dagproc:** write the dag row once when it has no asset condition ([#420](https://github.com/rodrigomcoelho/airflow-rust/issues/420)) ([e53f219](https://github.com/rodrigomcoelho/airflow-rust/commit/e53f219f14cfe844730afe8ad1a96ac88d8edb3e))
* **triggerer:** do not reload running triggers every second ([#418](https://github.com/rodrigomcoelho/airflow-rust/issues/418)) ([f109ac5](https://github.com/rodrigomcoelho/airflow-rust/commit/f109ac5ceefe53f6c7c4827c2bef5a97cb8d1771))


### Documentation

* fix stale steps in the READMEs, upgrade guide and component notes ([#452](https://github.com/rodrigomcoelho/airflow-rust/issues/452)) ([8e24e34](https://github.com/rodrigomcoelho/airflow-rust/commit/8e24e34d64f86ee7a2cad903d731d9760fb3c620))
* fix the upgrade guide order and name the cosign version needed ([#424](https://github.com/rodrigomcoelho/airflow-rust/issues/424)) ([a409cac](https://github.com/rodrigomcoelho/airflow-rust/commit/a409cac5d4eb4df37ecc633044b5744cfe257d0e))
* name 0.3.0 as the latest release in the READMEs ([#436](https://github.com/rodrigomcoelho/airflow-rust/issues/436)) ([efc8fc2](https://github.com/rodrigomcoelho/airflow-rust/commit/efc8fc2a75bd72049387f3b60246a395e1c6617f))
* refresh the port map and the gap inventories against main ([#451](https://github.com/rodrigomcoelho/airflow-rust/issues/451)) ([d3e2192](https://github.com/rodrigomcoelho/airflow-rust/commit/d3e2192fffbe7525b424bb3588618d30bc3a1bd1))
* release patches sooner, with a shorter soak ([#435](https://github.com/rodrigomcoelho/airflow-rust/issues/435)) ([51efd56](https://github.com/rodrigomcoelho/airflow-rust/commit/51efd56495fbb94df628ba810f579896f9926b6b))

## [0.3.0](https://github.com/rodrigomcoelho/airflow-rust/compare/v0.2.0...v0.3.0) (2026-12-28)


### Features

* **api:** call plugin listeners natively on state patches and asset events ([#380](https://github.com/rodrigomcoelho/airflow-rust/issues/380)) ([1a1140f](https://github.com/rodrigomcoelho/airflow-rust/commit/1a1140f7053bf143bf0c5f718f24a5d34c85cc6c))
* **api:** create the default connections natively ([#368](https://github.com/rodrigomcoelho/airflow-rust/issues/368)) ([d75393b](https://github.com/rodrigomcoelho/airflow-rust/commit/d75393b6c4bad2e49acdfab9fa5f4e5c2195a21f))
* **api:** native backfill, dag-version diff and dependency edge shapes ([#235](https://github.com/rodrigomcoelho/airflow-rust/issues/235)) ([19d2032](https://github.com/rodrigomcoelho/airflow-rust/commit/19d2032253cae314636338a2063a65f765098b62))
* **api:** native bulk pool, variable and connection writes for all auth managers ([#239](https://github.com/rodrigomcoelho/airflow-rust/issues/239)) ([68e68aa](https://github.com/rodrigomcoelho/airflow-rust/commit/68e68aa3c1e57ad9bb425f9c012c8e073feede01))
* **api:** native clear variants and dry-run shapes ([#234](https://github.com/rodrigomcoelho/airflow-rust/issues/234)) ([dc62091](https://github.com/rodrigomcoelho/airflow-rust/commit/dc62091f8e4bef5c72c54fdaeee9408af1fd8935))
* **api:** native list filters for DagRun and task-instance lists ([#233](https://github.com/rodrigomcoelho/airflow-rust/issues/233)) ([69c919f](https://github.com/rodrigomcoelho/airflow-rust/commit/69c919ff5e77c76e1df795cc089d440823c1df24))
* **api:** native readable-Dag filtering for restricted readers ([#237](https://github.com/rodrigomcoelho/airflow-rust/issues/237)) ([406e074](https://github.com/rodrigomcoelho/airflow-rust/commit/406e074520d7b9c8ba8c9a4d9aaa8d5c145bd9e6))
* **api:** port native Dag list filters and stats validation ([#228](https://github.com/rodrigomcoelho/airflow-rust/issues/228)) ([e04b315](https://github.com/rodrigomcoelho/airflow-rust/commit/e04b31562f446b46e48c70e181e1184c87ed257e))
* **api:** serve Dag, run, task and XCom writes natively without multi-team ([#323](https://github.com/rodrigomcoelho/airflow-rust/issues/323)) ([669ebc4](https://github.com/rodrigomcoelho/airflow-rust/commit/669ebc432ce828ead8ef49db3bb147ce7ce99356))
* **api:** serve openapi.json, Swagger UI and ReDoc natively ([#370](https://github.com/rodrigomcoelho/airflow-rust/issues/370)) ([c4149fc](https://github.com/rodrigomcoelho/airflow-rust/commit/c4149fcab8945841ef81098f7ce25b8c17819f94))
* **api:** serve the dagRuns and taskInstances batch lists natively ([#364](https://github.com/rodrigomcoelho/airflow-rust/issues/364)) ([02cbf55](https://github.com/rodrigomcoelho/airflow-rust/commit/02cbf558b49fcecb25b99aded130f3944f21afa0))
* **api:** serve the FAB users, roles, permissions and CLI token API natively ([#371](https://github.com/rodrigomcoelho/airflow-rust/issues/371)) ([fc0789e](https://github.com/rodrigomcoelho/airflow-rust/commit/fc0789e72dbe53c1d833e230f0c269cf66f6b0c0))
* **assets:** create and run asset watcher triggers ([#281](https://github.com/rodrigomcoelho/airflow-rust/issues/281)) ([190a73b](https://github.com/rodrigomcoelho/airflow-rust/commit/190a73bcd1d3ed9769c88cafd649326281005f0f))
* **assets:** map asset events through every built-in partition mapper ([#276](https://github.com/rodrigomcoelho/airflow-rust/issues/276)) ([651106d](https://github.com/rodrigomcoelho/airflow-rust/commit/651106dbdef8d619c1c3cf927670d747e8d5a7fa))
* **assets:** port the built-in partition mappers ([#270](https://github.com/rodrigomcoelho/airflow-rust/issues/270)) ([11d57a3](https://github.com/rodrigomcoelho/airflow-rust/commit/11d57a3fbba399fcf4cf58cc66ea353be8343615))
* **auth:** serve FAB login/logout and static assets natively ([#236](https://github.com/rodrigomcoelho/airflow-rust/issues/236)) ([cca93dd](https://github.com/rodrigomcoelho/airflow-rust/commit/cca93dddcb7a1dd124c88f6a11fe8120dbaa3b63))
* **bundle:** run provider Dag bundles through one refresh child ([#298](https://github.com/rodrigomcoelho/airflow-rust/issues/298)) ([3d21d23](https://github.com/rodrigomcoelho/airflow-rust/commit/3d21d239ed20ef895bc8fc604c2ce2ef060d9955))
* **callback:** decode executor callback payloads in Rust ([#220](https://github.com/rodrigomcoelho/airflow-rust/issues/220)) ([a01388a](https://github.com/rodrigomcoelho/airflow-rust/commit/a01388a49f2607aab0b3a247ae9058612cfff89e))
* **callback:** slim executor callback child to user callable invocation ([#227](https://github.com/rodrigomcoelho/airflow-rust/issues/227)) ([c97d6ce](https://github.com/rodrigomcoelho/airflow-rust/commit/c97d6ce8a531226635cf6e747312c6e8fcfa627d))
* **cli:** port default connections, db extras, jobs check edges and users commands ([#232](https://github.com/rodrigomcoelho/airflow-rust/issues/232)) ([e5a20e6](https://github.com/rodrigomcoelho/airflow-rust/commit/e5a20e624ce7a656737c57a472f9188ce0be31e8))
* **cli:** port pools, variables and connections admin commands ([#229](https://github.com/rodrigomcoelho/airflow-rust/issues/229)) ([9f6504d](https://github.com/rodrigomcoelho/airflow-rust/commit/9f6504d4b55766d8a034d32e6785be1edf4a505f))
* **config:** Redis TLS + global_keyprefix ([#313](https://github.com/rodrigomcoelho/airflow-rust/issues/313)) ([41b13ae](https://github.com/rodrigomcoelho/airflow-rust/commit/41b13ae2169fa5e488bc8a89ee8d75fb3d15cb48))
* **dagproc:** compute built-in next_dagrun in Rust ([#216](https://github.com/rodrigomcoelho/airflow-rust/issues/216)) ([5cc6cdf](https://github.com/rodrigomcoelho/airflow-rust/commit/5cc6cdfc24cd0b4fc4349ccf05ad2391a9c8db7e))
* **dagproc:** discover zip archives and configured Dag importers ([#238](https://github.com/rodrigomcoelho/airflow-rust/issues/238)) ([f55dce6](https://github.com/rodrigomcoelho/airflow-rust/commit/f55dce6b45c7692f6b385ae212d73f31c8ca8a7a))
* **dagproc:** incremental mtime/hash reparse and fast change pickup ([#230](https://github.com/rodrigomcoelho/airflow-rust/issues/230)) ([dde273d](https://github.com/rodrigomcoelho/airflow-rust/commit/dde273d8dfcbb13f6662d8f15f6dedb3d51250a4))
* **dagproc:** persist warm parse pool per parsing slot ([#213](https://github.com/rodrigomcoelho/airflow-rust/issues/213)) ([1badc16](https://github.com/rodrigomcoelho/airflow-rust/commit/1badc16e231d5b4b3e9c047bddde9cf702b69907))
* **dagproc:** port DagSerialization.to_dict to Rust over a neutral Dag IR ([#226](https://github.com/rodrigomcoelho/airflow-rust/issues/226)) ([c17483d](https://github.com/rodrigomcoelho/airflow-rust/commit/c17483dd4809a2cae16aae96f79acd5f3ded3e76))
* **dagproc:** sync asset definitions from parsed Dags ([#249](https://github.com/rodrigomcoelho/airflow-rust/issues/249)) ([3e03b05](https://github.com/rodrigomcoelho/airflow-rust/commit/3e03b057823865ace04c2658f4e2c9c99379189a))
* **dags:** call task_instance_mutation_hook on run creation ([#290](https://github.com/rodrigomcoelho/airflow-rust/issues/290)) ([fefb598](https://github.com/rodrigomcoelho/airflow-rust/commit/fefb5989f8d5e11ce328a76f9d1aafb463382c74))
* **dags:** create mapped task instances and regions with the run ([#266](https://github.com/rodrigomcoelho/airflow-rust/issues/266)) ([9f83bb8](https://github.com/rodrigomcoelho/airflow-rust/commit/9f83bb81f460565f35d6007f170c9891631044e8))
* **db:** upgrade existing metadata databases to the 3.4.1 head ([#255](https://github.com/rodrigomcoelho/airflow-rust/issues/255)) ([4728396](https://github.com/rodrigomcoelho/airflow-rust/commit/472839687f6dea421b96f3f54aebf3cbd04a1762))
* **execution:** admit mutations by live attempt on every route ([#307](https://github.com/rodrigomcoelho/airflow-rust/issues/307)) ([ad58ae4](https://github.com/rodrigomcoelho/airflow-rust/commit/ad58ae4de407c4ac6a16419046844cc931517359))
* **execution:** enforce the 3.4.1 token access rules in one place ([#282](https://github.com/rodrigomcoelho/airflow-rust/issues/282)) ([9f9d9c3](https://github.com/rodrigomcoelho/airflow-rust/commit/9f9d9c3671d33b0e95cd68473263833cae28a991))
* **execution:** port missing routes (callbacks, connection-tests, clear, legacy previous) ([#316](https://github.com/rodrigomcoelho/airflow-rust/issues/316)) ([0eaa681](https://github.com/rodrigomcoelho/airflow-rust/commit/0eaa6817361e381a69f782ecbf17fafc1e94bbb4))
* **execution:** register asset events on task success ([#263](https://github.com/rodrigomcoelho/airflow-rust/issues/263)) ([625e69b](https://github.com/rodrigomcoelho/airflow-rust/commit/625e69b59af4eab0fc56b9d3a2f29f3f1956182c))
* **execution:** scope XComs by team in multi-team mode ([#265](https://github.com/rodrigomcoelho/airflow-rust/issues/265)) ([ed21b1f](https://github.com/rodrigomcoelho/airflow-rust/commit/ed21b1f7912d4f3e0d324d6b0b1883da8d9505fb))
* **execution:** stop the remaining tasks of a fail_fast Dag on failure ([#274](https://github.com/rodrigomcoelho/airflow-rust/issues/274)) ([d0c07d3](https://github.com/rodrigomcoelho/airflow-rust/commit/d0c07d3af24695ba9e523293d71f4e8a20ca23fa))
* **execution:** support mapped and regional task instances on run and skip-downstream ([#250](https://github.com/rodrigomcoelho/airflow-rust/issues/250)) ([612c120](https://github.com/rodrigomcoelho/airflow-rust/commit/612c12060aa7e9e5d210146ee1efbab4302988b0))
* **extra-links:** resolve task scope and XCom links natively ([#225](https://github.com/rodrigomcoelho/airflow-rust/issues/225)) ([6365a1d](https://github.com/rodrigomcoelho/airflow-rust/commit/6365a1db6f002833d5be0957554465b0e0a3455e))
* **metadata:** cache metadata snapshot and shape responses in Rust ([#224](https://github.com/rodrigomcoelho/airflow-rust/issues/224)) ([15c80b2](https://github.com/rodrigomcoelho/airflow-rust/commit/15c80b2f0dc3e3bc2b26dedc7215277825fe696a))
* **scheduler:** create runs from asset events ([#272](https://github.com/rodrigomcoelho/airflow-rust/issues/272)) ([5274526](https://github.com/rodrigomcoelho/airflow-rust/commit/5274526e00aaa47a398838a2ac2583d005a32e26))
* **scheduler:** create runs from asset partition rows ([#284](https://github.com/rodrigomcoelho/airflow-rust/issues/284)) ([ec9e941](https://github.com/rodrigomcoelho/airflow-rust/commit/ec9e9417ce1b5f9b1eaaea4e215761a540b2ae8d))
* **scheduler:** defer start_from_trigger tasks instead of queueing them ([#311](https://github.com/rodrigomcoelho/airflow-rust/issues/311)) ([c0d051c](https://github.com/rodrigomcoelho/airflow-rust/commit/c0d051c3999c5414102d0b2657e87e9ca1af0513))
* **scheduler:** expand mapped task instances at scheduling time ([#277](https://github.com/rodrigomcoelho/airflow-rust/issues/277)) ([0458c45](https://github.com/rodrigomcoelho/airflow-rust/commit/0458c45eef9187a5c8e62df04a74a5945c327dc0))
* **scheduler:** lock per-run decisions and port the DagRun core state ([#256](https://github.com/rodrigomcoelho/airflow-rust/issues/256)) ([c0ae3f3](https://github.com/rodrigomcoelho/airflow-rust/commit/c0ae3f3c42437c7f6b7f4af037fd1c01205d5ff2))
* **scheduler:** pause a Dag after N consecutive failed runs ([#283](https://github.com/rodrigomcoelho/airflow-rust/issues/283)) ([6a4834c](https://github.com/rodrigomcoelho/airflow-rust/commit/6a4834c120e6b4d015a94c2e474dcd1f715dedec))
* **scheduler:** process Celery executor events ([#297](https://github.com/rodrigomcoelho/airflow-rust/issues/297)) ([0c040b8](https://github.com/rodrigomcoelho/airflow-rust/commit/0c040b86256eae66df228bd17ddd78082c6b34ef))
* **scheduler:** queue by reference limits with a starvation loop ([#295](https://github.com/rodrigomcoelho/airflow-rust/issues/295)) ([5b32559](https://github.com/rodrigomcoelho/airflow-rust/commit/5b32559ac390d86e86fc510878985903c3b702a9))
* **scheduler:** resolve configured executors and refuse unsupported ones ([#303](https://github.com/rodrigomcoelho/airflow-rust/issues/303)) ([a8125a6](https://github.com/rodrigomcoelho/airflow-rust/commit/a8125a638dfbcff4f569217e513a95444fbc6efa))
* **scheduler:** resolve per-index dependencies in mapped groups ([#296](https://github.com/rodrigomcoelho/airflow-rust/issues/296)) ([fc41f1a](https://github.com/rodrigomcoelho/airflow-rust/commit/fc41f1aedcd42b299c3a4a241889152a2ee0a1e6))
* **scheduler:** revise map indexes of expanded mapped tasks ([#312](https://github.com/rodrigomcoelho/airflow-rust/issues/312)) ([d71163d](https://github.com/rodrigomcoelho/airflow-rust/commit/d71163d773a9669984323bd50e6677b11c128f43))
* **scheduler:** run LocalExecutor through the native supervisor process ([#314](https://github.com/rodrigomcoelho/airflow-rust/issues/314)) ([758bd75](https://github.com/rodrigomcoelho/airflow-rust/commit/758bd751304828ffba7148a1064af90359edf029))
* **scheduler:** run task_instance_mutation_hook in Refresh mode at scheduling ([#315](https://github.com/rodrigomcoelho/airflow-rust/issues/315)) ([62d1489](https://github.com/rodrigomcoelho/airflow-rust/commit/62d1489d31da2eb9c8a3805fcb1cc3f1d1fabef6))
* **scheduler:** verify a running run against its changed Dag version ([#287](https://github.com/rodrigomcoelho/airflow-rust/issues/287)) ([016189a](https://github.com/rodrigomcoelho/airflow-rust/commit/016189a397beb6e2047a63613f17183b7aa911d0))
* **triggerer:** decrypt trigger kwargs in Rust ([#214](https://github.com/rodrigomcoelho/airflow-rust/issues/214)) ([2466124](https://github.com/rodrigomcoelho/airflow-rust/commit/2466124fddeab60e2f9592c1a3144aa997344a25))
* **triggerer:** give triggers their task context and an SDK bridge ([#258](https://github.com/rodrigomcoelho/airflow-rust/issues/258)) ([a7e676a](https://github.com/rodrigomcoelho/airflow-rust/commit/a7e676a95b8fbca6eca5ac792ab9225c73190322))
* **triggerer:** move trigger event serde/task-end protocol to Rust ([#217](https://github.com/rodrigomcoelho/airflow-rust/issues/217)) ([57fd48f](https://github.com/rodrigomcoelho/airflow-rust/commit/57fd48f76c4977c7a8753d84ae3a9b966c236277))
* **triggerer:** share one long-lived runner across triggers ([#251](https://github.com/rodrigomcoelho/airflow-rust/issues/251)) ([fcb7f32](https://github.com/rodrigomcoelho/airflow-rust/commit/fcb7f32b3d9880b781d4919b85c31f096c7b841f))
* **triggerer:** write trigger and callback log files and serve them ([#310](https://github.com/rodrigomcoelho/airflow-rust/issues/310)) ([e836fc0](https://github.com/rodrigomcoelho/airflow-rust/commit/e836fc0ff84e7f8ad34d7df7ec2dfd9220988cab))
* **ui:** serve i18n languages and locale bundles natively ([#223](https://github.com/rodrigomcoelho/airflow-rust/issues/223)) ([e064542](https://github.com/rodrigomcoelho/airflow-rust/commit/e064542cde371ca1f2104c35883eede89394ac1d))
* **worker:** kombu-compatible late ack and publish retries ([#268](https://github.com/rodrigomcoelho/airflow-rust/issues/268)) ([83c117f](https://github.com/rodrigomcoelho/airflow-rust/commit/83c117faf35723cab92edbe5d103521cac0340a6))
* **worker:** move supervisor protocol, state and log shipping to Rust ([#231](https://github.com/rodrigomcoelho/airflow-rust/issues/231)) ([4743aa7](https://github.com/rodrigomcoelho/airflow-rust/commit/4743aa7c9ea58f0c1ca18575e3cd6815ddd719eb))
* **worker:** reuse one Python bridge per worker slot ([#212](https://github.com/rodrigomcoelho/airflow-rust/issues/212)) ([49a2e48](https://github.com/rodrigomcoelho/airflow-rust/commit/49a2e4865e7ab467c163a81bee848691cbb56406))
* **worker:** warm shutdown on the first SIGTERM ([#269](https://github.com/rodrigomcoelho/airflow-rust/issues/269)) ([aa3bfd5](https://github.com/rodrigomcoelho/airflow-rust/commit/aa3bfd59a891bcdf16ef336f935b7df18e441ecb))
* **worker:** write Celery result rows for every workload attempt ([#289](https://github.com/rodrigomcoelho/airflow-rust/issues/289)) ([136e39e](https://github.com/rodrigomcoelho/airflow-rust/commit/136e39ee94efb80d25c28e0106ab18eb97ddc32a))


### Bug Fixes

* **api:** answer 502 when the proxied response is cut short ([#344](https://github.com/rodrigomcoelho/airflow-rust/issues/344)) ([36d8ae6](https://github.com/rodrigomcoelho/airflow-rust/commit/36d8ae6e072abcb1cdcc2c67502a9bc02d85285b))
* **api:** answer a task instance's trigger and triggerer job ([#378](https://github.com/rodrigomcoelho/airflow-rust/issues/378)) ([b515a5f](https://github.com/rodrigomcoelho/airflow-rust/commit/b515a5ff70812530fa912d0bd1c6769de1092df1))
* **api:** apply the bundle_version rule when clearing task instances ([#339](https://github.com/rodrigomcoelho/airflow-rust/issues/339)) ([db93d75](https://github.com/rodrigomcoelho/airflow-rust/commit/db93d753ddbccd51e3392c4ee27a1c3057835d58))
* **api:** ask a plugin timetable for the data interval of a manual run ([#357](https://github.com/rodrigomcoelho/airflow-rust/issues/357)) ([abb3463](https://github.com/rodrigomcoelho/airflow-rust/commit/abb3463e6e02393f7798ca353acf00d0f75045b8))
* **api:** authenticate before the native fallback checks ([#327](https://github.com/rodrigomcoelho/airflow-rust/issues/327)) ([675419e](https://github.com/rodrigomcoelho/airflow-rust/commit/675419ec577b5effbe8985a1f3389b19487567d6))
* **api:** bound multipart parsing on the login form ([#325](https://github.com/rodrigomcoelho/airflow-rust/issues/325)) ([11000cf](https://github.com/rodrigomcoelho/airflow-rust/commit/11000cf599a72727108a78fb2e7424477e44eb67))
* **api:** gate every route on the auth manager being native ([#246](https://github.com/rodrigomcoelho/airflow-rust/issues/246)) ([4323f67](https://github.com/rodrigomcoelho/airflow-rust/commit/4323f673540941018e973ad4897986026286dac3))
* **api:** keep a single database pool when the database is down at startup ([#360](https://github.com/rodrigomcoelho/airflow-rust/issues/360)) ([de5e02f](https://github.com/rodrigomcoelho/airflow-rust/commit/de5e02fcadd0fc7c8366180d85f5e16471ea19e3))
* **api:** keep archived attempts' notes on task instance patch ([#337](https://github.com/rodrigomcoelho/airflow-rust/issues/337)) ([6964aa1](https://github.com/rodrigomcoelho/airflow-rust/commit/6964aa1ea78f21913f2c5610588c166d1db0ba61))
* **api:** log a token revocation that cannot be recorded ([#328](https://github.com/rodrigomcoelho/airflow-rust/issues/328)) ([4644349](https://github.com/rodrigomcoelho/airflow-rust/commit/46443499937a35f3bd31ee02219e2604f0c77b5e))
* **api:** mask provider secrets in the config response ([#351](https://github.com/rodrigomcoelho/airflow-rust/issues/351)) ([c855ef5](https://github.com/rodrigomcoelho/airflow-rust/commit/c855ef59fa9015f0fa0986da92c786b8dfefcae4))
* **api:** match mapped rows and refuse loop rows on bulk task instance writes ([#365](https://github.com/rodrigomcoelho/airflow-rust/issues/365)) ([875cf26](https://github.com/rodrigomcoelho/airflow-rust/commit/875cf26e94b787b99aadf2b7d8650d207f46da3b))
* **api:** match the Dag id prefix case-sensitively when patching Dags ([#367](https://github.com/rodrigomcoelho/airflow-rust/issues/367)) ([aed2dcc](https://github.com/rodrigomcoelho/airflow-rust/commit/aed2dcc03a9aacec9dd2f28288fdec0e4e70253d))
* **api:** read and write pre-3.4 XCom rows natively ([#382](https://github.com/rodrigomcoelho/airflow-rust/issues/382)) ([e926810](https://github.com/rodrigomcoelho/airflow-rust/commit/e9268107b11ab78c00ffe0ca82d7c05711882351))
* **api:** stream task logs instead of loading them whole ([#350](https://github.com/rodrigomcoelho/airflow-rust/issues/350)) ([ff8214f](https://github.com/rodrigomcoelho/airflow-rust/commit/ff8214ff789fe318bb3c237f139e51562b2c85a8))
* **api:** write the reference's task columns on clear ([#338](https://github.com/rodrigomcoelho/airflow-rust/issues/338)) ([0903fd1](https://github.com/rodrigomcoelho/airflow-rust/commit/0903fd115350c038f73322b41c1ca8c5effb3e45))
* **ci:** allow cutting a release candidate from a merged release tag ([#208](https://github.com/rodrigomcoelho/airflow-rust/issues/208)) ([c2b1b03](https://github.com/rodrigomcoelho/airflow-rust/commit/c2b1b032aeb5bad31086f035d705ff2bc45ba982))
* **ci:** grant the release candidate callees the permissions they request ([#210](https://github.com/rodrigomcoelho/airflow-rust/issues/210)) ([66fcd88](https://github.com/rodrigomcoelho/airflow-rust/commit/66fcd88e894acb6ceeaa28da98f79cdd05d90d07))
* **cli:** fail an import that stops half way instead of running it again ([#377](https://github.com/rodrigomcoelho/airflow-rust/issues/377)) ([5c60fbc](https://github.com/rodrigomcoelho/airflow-rust/commit/5c60fbc461127348cf124145e2871298c2800920))
* **cli:** judge each job by its own type's threshold in jobs check ([#384](https://github.com/rodrigomcoelho/airflow-rust/issues/384)) ([2f66c5c](https://github.com/rodrigomcoelho/airflow-rust/commit/2f66c5cad43f483b88d86aa7d3b8f2c07423d305))
* **cli:** make the packaged airflow fallback execute the image Python CLI ([#215](https://github.com/rodrigomcoelho/airflow-rust/issues/215)) ([d6c5bb7](https://github.com/rodrigomcoelho/airflow-rust/commit/d6c5bb7403911aab85ac882a8c41b27155253b53))
* **cli:** match env connection extra encryption flag to Airflow 3.4.1 ([#318](https://github.com/rodrigomcoelho/airflow-rust/issues/318)) ([18999e8](https://github.com/rodrigomcoelho/airflow-rust/commit/18999e82d9d4c21b5a7b161b160193a38e8ec74b))
* **cli:** pass stop signals to the daemons the airflow command starts ([#395](https://github.com/rodrigomcoelho/airflow-rust/issues/395)) ([507192d](https://github.com/rodrigomcoelho/airflow-rust/commit/507192d1bd44bf9d1f14f558082ce1eed19e5e77))
* **compose:** let LocalExecutor tasks drain when the stack stops ([#402](https://github.com/rodrigomcoelho/airflow-rust/issues/402)) ([11bf2d7](https://github.com/rodrigomcoelho/airflow-rust/commit/11bf2d79878110bf72330d188e9860be04a55a58))
* **compose:** replace Python worker healthcheck with native Rust check ([#221](https://github.com/rodrigomcoelho/airflow-rust/issues/221)) ([92d301c](https://github.com/rodrigomcoelho/airflow-rust/commit/92d301c3a5c53192da805de047ed5fa01c9d07b5))
* **compose:** seed airflow.cfg with the Rust config writer ([#219](https://github.com/rodrigomcoelho/airflow-rust/issues/219)) ([0d77959](https://github.com/rodrigomcoelho/airflow-rust/commit/0d7795994d4940378471e570b09c82beababc917))
* **config:** honour the Celery broker, execution URL, token TTL, log path and default owner ([#288](https://github.com/rodrigomcoelho/airflow-rust/issues/288)) ([b355e18](https://github.com/rodrigomcoelho/airflow-rust/commit/b355e181a140d83c1dc72c8e971b32dd9b5b8906))
* **config:** read and interpolate airflow.cfg like Airflow ([#358](https://github.com/rodrigomcoelho/airflow-rust/issues/358)) ([bb2aaa1](https://github.com/rodrigomcoelho/airflow-rust/commit/bb2aaa1e6749e090077e87344ee73198fa64ebbb))
* **config:** resolve _cmd variants and read the database URL from the configuration ([#324](https://github.com/rodrigomcoelho/airflow-rust/issues/324)) ([7f03c1c](https://github.com/rodrigomcoelho/airflow-rust/commit/7f03c1c46986367a01c6385ee471910a945e84bb))
* **config:** resolve the daemon hostname through hostname_callable ([#305](https://github.com/rodrigomcoelho/airflow-rust/issues/305)) ([9a0e6f4](https://github.com/rodrigomcoelho/airflow-rust/commit/9a0e6f444912e4dbcfaf16b81a6940fec39f0a2d))
* **conn:** do not crash on a percent sign before non-ASCII text ([#359](https://github.com/rodrigomcoelho/airflow-rust/issues/359)) ([963a4d1](https://github.com/rodrigomcoelho/airflow-rust/commit/963a4d1fda39cd94697bb6236fe6a0091012b318))
* **dag-processor:** compute the next run on a priority reparse ([#341](https://github.com/rodrigomcoelho/airflow-rust/issues/341)) ([de124c3](https://github.com/rodrigomcoelho/airflow-rust/commit/de124c355471899c8ee4c3e5363e440fd929bfa0))
* **dag-processor:** describe common cron schedules like Airflow ([#388](https://github.com/rodrigomcoelho/airflow-rust/issues/388)) ([a0518e4](https://github.com/rodrigomcoelho/airflow-rust/commit/a0518e4b94f5c6463baa47a16c102d8339af663d))
* **dag-processor:** give each processor its own directory in the shared workdir ([#387](https://github.com/rodrigomcoelho/airflow-rust/issues/387)) ([0acd489](https://github.com/rodrigomcoelho/airflow-rust/commit/0acd489e784f582ae13b831393a538568f1a2646))
* **dag-processor:** keep running when a callback child or a transient database error fails ([#340](https://github.com/rodrigomcoelho/airflow-rust/issues/340)) ([fd3b133](https://github.com/rodrigomcoelho/airflow-rust/commit/fd3b13327c3a7f4d56588fe7c6bd58e7d4bcca67))
* **dag-processor:** keep the bundle child and its locks after a bundle error ([#383](https://github.com/rodrigomcoelho/airflow-rust/issues/383)) ([c4c7e59](https://github.com/rodrigomcoelho/airflow-rust/commit/c4c7e593d691e2f18c4893c3418a1b77c8c1d958))
* **dag-processor:** parse a large load in slices ([#342](https://github.com/rodrigomcoelho/airflow-rust/issues/342)) ([795bb90](https://github.com/rodrigomcoelho/airflow-rust/commit/795bb9015750c6ee9da45e4374d14ff721bbbc32))
* **dagproc:** honour the Dag defaults, owner links, health threshold and --bundle-name ([#291](https://github.com/rodrigomcoelho/airflow-rust/issues/291)) ([6926959](https://github.com/rodrigomcoelho/airflow-rust/commit/6926959b782da6890645892b7b79e38dc82bfef5))
* **dagproc:** mark members of an unreadable ZIP stale with the built-in importers ([#376](https://github.com/rodrigomcoelho/airflow-rust/issues/376)) ([7229a5e](https://github.com/rodrigomcoelho/airflow-rust/commit/7229a5e7dad7f9b1d08b657a04a792ae6ee3637c))
* **dagproc:** pair parse outputs with their manifest index ([#257](https://github.com/rodrigomcoelho/airflow-rust/issues/257)) ([58d51dd](https://github.com/rodrigomcoelho/airflow-rust/commit/58d51ddf948cf447adc77eb996409ed7ccd6098b))
* **dagproc:** retry database write errors and isolate one Dag's write failure ([#285](https://github.com/rodrigomcoelho/airflow-rust/issues/285)) ([3699b4c](https://github.com/rodrigomcoelho/airflow-rust/commit/3699b4c5fdfb9eab376529708786c8bace9f58f3))
* **dags:** apply effective task settings to task instances ([#240](https://github.com/rodrigomcoelho/airflow-rust/issues/240)) ([315b4e0](https://github.com/rodrigomcoelho/airflow-rust/commit/315b4e0b9d56d11048864383205937dc43e17abf))
* **dags:** set task_instance.updated_at in every writer ([#308](https://github.com/rodrigomcoelho/airflow-rust/issues/308)) ([d1ac6c1](https://github.com/rodrigomcoelho/airflow-rust/commit/d1ac6c13fd473944e6b07872320d78c003e7fa8e))
* **db:** enable TLS for PostgreSQL connections ([#326](https://github.com/rodrigomcoelho/airflow-rust/issues/326)) ([26e8335](https://github.com/rodrigomcoelho/airflow-rust/commit/26e8335106c0889f7c2fe0a730a6181ad03f9046))
* **db:** honour sql_alchemy_engine_args in the shared pool ([#361](https://github.com/rodrigomcoelho/airflow-rust/issues/361)) ([af509ba](https://github.com/rodrigomcoelho/airflow-rust/commit/af509ba1b0a778a39ba7723624bb4aaee6a1a829))
* **db:** rewrite compressed Airflow serialized Dags to data ([#241](https://github.com/rodrigomcoelho/airflow-rust/issues/241)) ([ea0192e](https://github.com/rodrigomcoelho/airflow-rust/commit/ea0192e75408d8a62e4ee13dcd3ecb8810e0cae2))
* **db:** size the pool from [database] options and log connection errors ([#347](https://github.com/rodrigomcoelho/airflow-rust/issues/347)) ([a4eeccd](https://github.com/rodrigomcoelho/airflow-rust/commit/a4eeccd90d72bb43cd862763aaaac38338f95ab0))
* **execution:** answer 404 for a task group of an unknown Dag ([#262](https://github.com/rodrigomcoelho/airflow-rust/issues/262)) ([12884b3](https://github.com/rodrigomcoelho/airflow-rust/commit/12884b3d80951cefc8227bc270fe6ac7431356f0))
* **execution:** archive restarting attempts on server termination ([#252](https://github.com/rodrigomcoelho/airflow-rust/issues/252)) ([45031c7](https://github.com/rodrigomcoelho/airflow-rust/commit/45031c7690fff26b555fafcd4eb6029a322af490))
* **execution:** match 3.4.1 deferral resume and next_kwargs writes ([#243](https://github.com/rodrigomcoelho/airflow-rust/issues/243)) ([d473133](https://github.com/rodrigomcoelho/airflow-rust/commit/d473133b23faaadfcfaac6943ac7d03cb321ef61))
* **execution:** partition dates, HITL body and the variable value alias ([#286](https://github.com/rodrigomcoelho/airflow-rust/issues/286)) ([39d79eb](https://github.com/rodrigomcoelho/airflow-rust/commit/39d79eb62626b35811632120330571e20235baa8))
* **execution:** port deferred timeouts, HITL park race and retry successor ([#245](https://github.com/rodrigomcoelho/airflow-rust/issues/245)) ([a80b438](https://github.com/rodrigomcoelho/airflow-rust/commit/a80b438ba5451c02b52dce0f7a400b8f11425819))
* **execution:** port XCom sequence reads and mapped-length writes ([#253](https://github.com/rodrigomcoelho/airflow-rust/issues/253)) ([407a267](https://github.com/rodrigomcoelho/airflow-rust/commit/407a267645cebe53ce2c67c290d37c6604959ef5))
* **execution:** refresh execution tokens before they expire ([#244](https://github.com/rodrigomcoelho/airflow-rust/issues/244)) ([9e6db22](https://github.com/rodrigomcoelho/airflow-rust/commit/9e6db226ef3114fad9c0f000ef1676ccb517972f))
* **execution:** resolve secrets through the 3.4.1 backend chain ([#248](https://github.com/rodrigomcoelho/airflow-rust/issues/248)) ([353dfcc](https://github.com/rodrigomcoelho/airflow-rust/commit/353dfccb14c91e1efd4c90e041b8b06b498d23a7))
* **execution:** resolve task groups and loop regions in task-instance reads ([#254](https://github.com/rodrigomcoelho/airflow-rust/issues/254)) ([2789e3c](https://github.com/rodrigomcoelho/airflow-rust/commit/2789e3cacf7471a6c280da42056293b78a5dd7ee))
* **fab:** check passwords on the blocking pool ([#329](https://github.com/rodrigomcoelho/airflow-rust/issues/329)) ([68bce9a](https://github.com/rodrigomcoelho/airflow-rust/commit/68bce9a438c7cf976715a639d616fe39896ccbe5))
* **harness:** derive the expected Dag count from the seed in dagproc harnesses ([#218](https://github.com/rodrigomcoelho/airflow-rust/issues/218)) ([5956f5e](https://github.com/rodrigomcoelho/airflow-rust/commit/5956f5ed3a9b80ce2436282e685d78064ee39f2d))
* **harness:** stabilize failing parity steps on GitHub ([#319](https://github.com/rodrigomcoelho/airflow-rust/issues/319)) ([941fe20](https://github.com/rodrigomcoelho/airflow-rust/commit/941fe207fd8ed229c1ce3682e151ee0ee23ee388))
* **scheduler:** add the missing partition_unreachable_seen field in the dag_changed test ([#293](https://github.com/rodrigomcoelho/airflow-rust/issues/293)) ([f100f01](https://github.com/rodrigomcoelho/airflow-rust/commit/f100f01a72dc419cb32c8d4c14d8de1685838d4b))
* **scheduler:** bound executor callbacks and wait for them on stop ([#356](https://github.com/rodrigomcoelho/airflow-rust/issues/356)) ([03a3f7e](https://github.com/rodrigomcoelho/airflow-rust/commit/03a3f7e38d3842fd74c2e5621fa9bfee3d996b75))
* **scheduler:** compute retry_at with exponential backoff ([#317](https://github.com/rodrigomcoelho/airflow-rust/issues/317)) ([a3154fe](https://github.com/rodrigomcoelho/airflow-rust/commit/a3154fed4a31a4980db49886b03fe33121b69677))
* **scheduler:** decide branch skips per map index ([#299](https://github.com/rodrigomcoelho/airflow-rust/issues/299)) ([1a96c60](https://github.com/rodrigomcoelho/airflow-rust/commit/1a96c6037d4e5c51b81878b43f530cb2705e9991))
* **scheduler:** handle missed deadlines in one transaction ([#354](https://github.com/rodrigomcoelho/airflow-rust/issues/354)) ([f2b06b4](https://github.com/rodrigomcoelho/airflow-rust/commit/f2b06b4053ca96f284b5538440a8e8d2d74d06b3))
* **scheduler:** keep a human answer during the HITL timeout sweep ([#336](https://github.com/rodrigomcoelho/airflow-rust/issues/336)) ([a420a8f](https://github.com/rodrigomcoelho/airflow-rust/commit/a420a8f0a885cc0afe83d1e48ae8ecdf89452ed5))
* **scheduler:** keep Dags with unported timetables out of the due batch ([#333](https://github.com/rodrigomcoelho/airflow-rust/issues/333)) ([05cf22f](https://github.com/rodrigomcoelho/airflow-rust/commit/05cf22faa888c46619255f04b0fefb8f3e103fce))
* **scheduler:** move failing runs to the back of the scheduling batch ([#335](https://github.com/rodrigomcoelho/airflow-rust/issues/335)) ([6b3af00](https://github.com/rodrigomcoelho/airflow-rust/commit/6b3af00a34a3073ccf8bd3591d10f1b95f1e3da8))
* **scheduler:** publish the whole queued batch when a database write fails ([#379](https://github.com/rodrigomcoelho/airflow-rust/issues/379)) ([ba6d334](https://github.com/rodrigomcoelho/airflow-rust/commit/ba6d3349543826e5b4818dd747a66703e7fcb149))
* **scheduler:** route tasks to their queue and let the worker serve a queue list ([#247](https://github.com/rodrigomcoelho/airflow-rust/issues/247)) ([a676452](https://github.com/rodrigomcoelho/airflow-rust/commit/a67645254df6d1e5f13f28d0b7ac4d8b566b3b07))
* **scheduler:** run on_failure_callback when a task stays stuck in queued ([#373](https://github.com/rodrigomcoelho/airflow-rust/issues/373)) ([4cda437](https://github.com/rodrigomcoelho/airflow-rust/commit/4cda4372a0e53a74c2a4501618cb3c1cfd8626e1))
* **scheduler:** shut the executor down on SIGTERM and SIGINT like Airflow 3.4.1 ([#320](https://github.com/rodrigomcoelho/airflow-rust/issues/320)) ([9abce79](https://github.com/rodrigomcoelho/airflow-rust/commit/9abce79d4e345b18039340508f5ed86725c4401f))
* **scheduler:** skip unreadable serialized Dags instead of failing the pass ([#273](https://github.com/rodrigomcoelho/airflow-rust/issues/273)) ([453759e](https://github.com/rodrigomcoelho/airflow-rust/commit/453759e6611f16bfb0f480a79751d1958ca270c2))
* **scheduler:** sleep between loop passes only when idle ([#346](https://github.com/rodrigomcoelho/airflow-rust/issues/346)) ([e409333](https://github.com/rodrigomcoelho/airflow-rust/commit/e40933332e128f704001f9b9148a354054108880))
* **scheduler:** sum pool slots and carry the run bundle version ([#292](https://github.com/rodrigomcoelho/airflow-rust/issues/292)) ([9f2adf2](https://github.com/rodrigomcoelho/airflow-rust/commit/9f2adf266286bacf60fab52cbf0b5af0ff980980))
* **triggerer:** do not cancel triggers when the owner lookup fails ([#332](https://github.com/rodrigomcoelho/airflow-rust/issues/332)) ([9fe2d34](https://github.com/rodrigomcoelho/airflow-rust/commit/9fe2d342d71c2a8d808ff4aa7589994fd80a5d4a))
* **triggerer:** give the callback create command its trigger id ([#302](https://github.com/rodrigomcoelho/airflow-rust/issues/302)) ([8937576](https://github.com/rodrigomcoelho/airflow-rust/commit/893757685c53a067602fa92bfbd31a7d6ca2ff4b))
* **triggerer:** keep reading the runner stderr past bytes that are not UTF-8 ([#372](https://github.com/rodrigomcoelho/airflow-rust/issues/372)) ([ffb7dcd](https://github.com/rodrigomcoelho/airflow-rust/commit/ffb7dcd9f45ac54796f62b18a0cb69633495e1c4))
* **triggerer:** keep tasks deferred when the triggerer stops ([#331](https://github.com/rodrigomcoelho/airflow-rust/issues/331)) ([49d0c5d](https://github.com/rodrigomcoelho/airflow-rust/commit/49d0c5d4bf21a22f8e1c76de68375243b703166d))
* **triggerer:** restart the runner when a trigger event cannot be saved ([#366](https://github.com/rodrigomcoelho/airflow-rust/issues/366)) ([76a851d](https://github.com/rodrigomcoelho/airflow-rust/commit/76a851d9266e61ef7f895e1233054aac19b98d99))
* **triggerer:** route task-end events, honor queues and lock assignments ([#259](https://github.com/rodrigomcoelho/airflow-rust/issues/259)) ([7236503](https://github.com/rodrigomcoelho/airflow-rust/commit/7236503adc13b624593b0adea0d1be133df5c28b))
* **ui-parity:** tolerate one hour on day-granular ticks ([#300](https://github.com/rodrigomcoelho/airflow-rust/issues/300)) ([7c5b813](https://github.com/rodrigomcoelho/airflow-rust/commit/7c5b81383462b04adb50d19cc50937b73fc9f6d1))
* **ui-parity:** wait for the Monaco editors to settle before capturing ([#306](https://github.com/rodrigomcoelho/airflow-rust/issues/306)) ([dc0c046](https://github.com/rodrigomcoelho/airflow-rust/commit/dc0c04642918b7f0de9e93a1f24aa0ba4abb82d8))
* **ui:** do not drop an invalid or cleared connection extra ([#343](https://github.com/rodrigomcoelho/airflow-rust/issues/343)) ([0ade1e5](https://github.com/rodrigomcoelho/airflow-rust/commit/0ade1e5c088551439965fe12fd521372d8c90d67))
* **ui:** keep log search highlights on the match and cut their cost on long lines ([#385](https://github.com/rodrigomcoelho/airflow-rust/issues/385)) ([79dd6aa](https://github.com/rodrigomcoelho/airflow-rust/commit/79dd6aa525196fc545fe1a20aa8fdae8eff389fd))
* **ui:** keep the security page frame on the same origin ([#352](https://github.com/rodrigomcoelho/airflow-rust/issues/352)) ([cdc7a04](https://github.com/rodrigomcoelho/airflow-rust/commit/cdc7a044cd7a459d9cf16c63e51974cda3c4d360))
* **ui:** let polling wait for the request in flight ([#349](https://github.com/rodrigomcoelho/airflow-rust/issues/349)) ([aee58f6](https://github.com/rodrigomcoelho/airflow-rust/commit/aee58f65a17fdb239bd39eaa43805a6ddabd9b32))
* **ui:** list XComs of a Dag with more than one version ([#374](https://github.com/rodrigomcoelho/airflow-rust/issues/374)) ([06062df](https://github.com/rodrigomcoelho/airflow-rust/commit/06062df00fd182033d6950b49a6863a1fdd2df76))
* **ui:** send whole numbers from numeric form fields as integers ([#345](https://github.com/rodrigomcoelho/airflow-rust/issues/345)) ([d08877f](https://github.com/rodrigomcoelho/airflow-rust/commit/d08877f08994a68d9b28405a9eaea814453986b2))
* **ui:** show translation markers in names as plain text ([#353](https://github.com/rodrigomcoelho/airflow-rust/issues/353)) ([7eab926](https://github.com/rodrigomcoelho/airflow-rust/commit/7eab9267f5243565b71544db8e49e671570455da))
* **worker:** fail Execution API calls whose response cannot be read ([#334](https://github.com/rodrigomcoelho/airflow-rust/issues/334)) ([5482f73](https://github.com/rodrigomcoelho/airflow-rust/commit/5482f73cea181d248077e0b7a7d2ea1ca1e3d2be))


### Performance Improvements

* **dagproc:** batch a file's tags, import errors and warnings ([#279](https://github.com/rodrigomcoelho/airflow-rust/issues/279)) ([012c727](https://github.com/rodrigomcoelho/airflow-rust/commit/012c727db2dfe74d64061abb9dca0c6369bafaa2))
* **dagproc:** stream parse results over one shared queue ([#260](https://github.com/rodrigomcoelho/airflow-rust/issues/260)) ([5818ebc](https://github.com/rodrigomcoelho/airflow-rust/commit/5818ebc92907cc33307c2d66359c4669001beb10))
* **execution:** read consumed asset events only for runs that have them ([#275](https://github.com/rodrigomcoelho/airflow-rust/issues/275)) ([391faa1](https://github.com/rodrigomcoelho/airflow-rust/commit/391faa1c7ad463886f7be0221aee40c3ec635250))
* **ui:** read only the dependencies of each Dag for the dependency graph ([#386](https://github.com/rodrigomcoelho/airflow-rust/issues/386)) ([8d6aa3c](https://github.com/rodrigomcoelho/airflow-rust/commit/8d6aa3c5b428716595dd3e2471ca2efffe1780e3))
* **worker:** pre-import Airflow's parse modules in the task zygote ([#355](https://github.com/rodrigomcoelho/airflow-rust/issues/355)) ([d6f0600](https://github.com/rodrigomcoelho/airflow-rust/commit/d6f060006a5ca70f9539b673f0d9c85951147165))


### Refactors

* split the API router and the CLI into one module per family ([#362](https://github.com/rodrigomcoelho/airflow-rust/issues/362)) ([3caa12d](https://github.com/rodrigomcoelho/airflow-rust/commit/3caa12d2ad32d0c20d6fb6a32e6c4823ce75fc72))


### Documentation

* add functional inventory of Airflow 3.4.1 gaps ([#242](https://github.com/rodrigomcoelho/airflow-rust/issues/242)) ([2074533](https://github.com/rodrigomcoelho/airflow-rust/commit/2074533ec93c9bdaf719a32fcbd3a0581d4b0985))
* add preliminary benchmark against Airflow 3.4.1 to the README ([#330](https://github.com/rodrigomcoelho/airflow-rust/issues/330)) ([89311d6](https://github.com/rodrigomcoelho/airflow-rust/commit/89311d652cd6e7be9322556c4877cd15b00dfa1b))
* add upgrade and rollback notes, release checklist and patch policy ([#401](https://github.com/rodrigomcoelho/airflow-rust/issues/401)) ([026e2c2](https://github.com/rodrigomcoelho/airflow-rust/commit/026e2c2565bb8e3a1583c4cea5604b7ceadf1d70))
* refresh the Airflow 3.4.1 functional gaps and Python boundary inventory ([#267](https://github.com/rodrigomcoelho/airflow-rust/issues/267)) ([04ff4ee](https://github.com/rodrigomcoelho/airflow-rust/commit/04ff4eeaab5579722dbd93a49c391293c9d8c0c4))
* rewrite Python runtime boundary audit for v0.2.0 ([#211](https://github.com/rodrigomcoelho/airflow-rust/issues/211)) ([f011daf](https://github.com/rodrigomcoelho/airflow-rust/commit/f011dafe3014b9273e25479d1c60545aad9e3228))
* sync both READMEs with main ([#389](https://github.com/rodrigomcoelho/airflow-rust/issues/389)) ([901e72f](https://github.com/rodrigomcoelho/airflow-rust/commit/901e72f38342e0337f7bf5238397d668027c02c6))
* update RELEASING.md to the current release flow ([#400](https://github.com/rodrigomcoelho/airflow-rust/issues/400)) ([8650143](https://github.com/rodrigomcoelho/airflow-rust/commit/8650143d56797eb3a99dd4652fe742b8d6a0fc02))
* update the upgrade guide for the scheduler stop order ([#403](https://github.com/rodrigomcoelho/airflow-rust/issues/403)) ([50dad95](https://github.com/rodrigomcoelho/airflow-rust/commit/50dad9578f42af4b6f5353153ec7bf6c04345a7c))


### CI/CD

* accept the kept artifact when one build job is rerun ([#261](https://github.com/rodrigomcoelho/airflow-rust/issues/261)) ([74ced09](https://github.com/rodrigomcoelho/airflow-rust/commit/74ced0904e618cf266735bc6509102e2fdcf6d09))
* balance the UI parity shards by test time and split the multi-team run ([#392](https://github.com/rodrigomcoelho/airflow-rust/issues/392)) ([65a8ca6](https://github.com/rodrigomcoelho/airflow-rust/commit/65a8ca656e68cba3c0e57dacddd9bb7816afba01))
* keep matrix expressions out of skippable job names ([#322](https://github.com/rodrigomcoelho/airflow-rust/issues/322)) ([7a85db3](https://github.com/rodrigomcoelho/airflow-rust/commit/7a85db3c2beee5fd3760095226ba02fa6040ac11))
* keep the pinned actions current with one grouped pull request a week ([#397](https://github.com/rodrigomcoelho/airflow-rust/issues/397)) ([98a8a1f](https://github.com/rodrigomcoelho/airflow-rust/commit/98a8a1f0b854c0648d85c514a21dceab17445186))
* pull the reference images while the harness installs Airflow ([#393](https://github.com/rodrigomcoelho/airflow-rust/issues/393)) ([dde7c09](https://github.com/rodrigomcoelho/airflow-rust/commit/dde7c09f86cb4ccfb0599ba625ddc3fd69a6f6c3))
* retry the quick start downloads ([#321](https://github.com/rodrigomcoelho/airflow-rust/issues/321)) ([c53bdae](https://github.com/rodrigomcoelho/airflow-rust/commit/c53bdae89fa1c9e1bb43c2fae0a1930e2220ab9e))
* run the A/B harness against the original stack on hosted runners ([#278](https://github.com/rodrigomcoelho/airflow-rust/issues/278)) ([e1d780c](https://github.com/rodrigomcoelho/airflow-rust/commit/e1d780caae9336d4b63d9c619c4d7ba133536f2f))
* run the database tests ([#381](https://github.com/rodrigomcoelho/airflow-rust/issues/381)) ([c611afd](https://github.com/rodrigomcoelho/airflow-rust/commit/c611afd593ea68ade293e15aa01da46d336e02c0))
* schedule the parity harness nightly, grouped from all.sh ([#304](https://github.com/rodrigomcoelho/airflow-rust/issues/304)) ([eb78799](https://github.com/rodrigomcoelho/airflow-rust/commit/eb78799e5725e1bacbca41440ce20d490ed2a13b))
* skip the heavy jobs for documentation and harness scripts ([#280](https://github.com/rodrigomcoelho/airflow-rust/issues/280)) ([e7c1c8c](https://github.com/rodrigomcoelho/airflow-rust/commit/e7c1c8cab76881514d9c38587994882978b8e0f8))
* start the image tests after their build jobs ([#294](https://github.com/rodrigomcoelho/airflow-rust/issues/294)) ([3187d15](https://github.com/rodrigomcoelho/airflow-rust/commit/3187d159829fe272410870f664979e66d8fea3fb))
* write the lint and harness build caches from main only ([#396](https://github.com/rodrigomcoelho/airflow-rust/issues/396)) ([3a0f79e](https://github.com/rodrigomcoelho/airflow-rust/commit/3a0f79e89c131005d3ff513c356242e7336ec2ca))


### Dependencies

* ignore local files left from the old layout ([#264](https://github.com/rodrigomcoelho/airflow-rust/issues/264)) ([d7fe0a8](https://github.com/rodrigomcoelho/airflow-rust/commit/d7fe0a8778d91a3922d3d694115d279faa332134))

## [0.2.0](https://github.com/rodrigomcoelho/airflow-rust/compare/v0.1.1...v0.2.0) (2026-12-21)


### Features

* **api:** add Audit Log cursor pagination ([#199](https://github.com/rodrigomcoelho/airflow-rust/issues/199)) ([11a0be8](https://github.com/rodrigomcoelho/airflow-rust/commit/11a0be87b75d406357106787c6660f517a1cdf5d))
* **api:** add native dagBundles detail/files and plugins importErrors routes ([#181](https://github.com/rodrigomcoelho/airflow-rust/issues/181)) ([30ca1f7](https://github.com/rodrigomcoelho/airflow-rust/commit/30ca1f74b3cd49896e35947c60891daa21acf774))
* **api:** add native keyset cursor pagination for dag runs and task instances ([#186](https://github.com/rodrigomcoelho/airflow-rust/issues/186)) ([b100e1d](https://github.com/rodrigomcoelho/airflow-rust/commit/b100e1dfd9d2f71a546fb4a936ab1484733f6f51))
* **api:** add native xcom deserialize/stringify handling ([#178](https://github.com/rodrigomcoelho/airflow-rust/issues/178)) ([f3a5cdd](https://github.com/rodrigomcoelho/airflow-rust/commit/f3a5cdd2882a023937d165f9415a3ecc153f8818))
* **api:** apply task-group and xcom list filters ([#182](https://github.com/rodrigomcoelho/airflow-rust/issues/182)) ([e9b6445](https://github.com/rodrigomcoelho/airflow-rust/commit/e9b6445ad11f73e819b50286460cd5c19ad18fc1))
* **api:** negotiate Execution API versions and encrypt trigger kwargs ([#188](https://github.com/rodrigomcoelho/airflow-rust/issues/188)) ([a76b9a4](https://github.com/rodrigomcoelho/airflow-rust/commit/a76b9a4c915099e5ff7ec1cc43f6aa706f44e47c))
* **api:** read region and rotated task logs natively ([#157](https://github.com/rodrigomcoelho/airflow-rust/issues/157)) ([d3eb1ff](https://github.com/rodrigomcoelho/airflow-rust/commit/d3eb1ff2fd6ae5c1021e3dc5b39ec12e8cd6c0ad))
* **api:** read the triggerer log server natively for trigger logs ([#166](https://github.com/rodrigomcoelho/airflow-rust/issues/166)) ([4ca98d7](https://github.com/rodrigomcoelho/airflow-rust/commit/4ca98d7b7d5fee346ac33f10fd3bcf85dd826364))
* **api:** read the worker log server natively for task logs ([#162](https://github.com/rodrigomcoelho/airflow-rust/issues/162)) ([fa50530](https://github.com/rodrigomcoelho/airflow-rust/commit/fa50530d6759c117615c0b3e0dd8bef1fd0be96e))
* **api:** render custom task log filename templates natively ([#158](https://github.com/rodrigomcoelho/airflow-rust/issues/158)) ([8911fd8](https://github.com/rodrigomcoelho/airflow-rust/commit/8911fd80177656db4dc6657e22a9fb0e19f371d3))
* **api:** route mapped task-instance and try reads natively ([#179](https://github.com/rodrigomcoelho/airflow-rust/issues/179)) ([8d3b6db](https://github.com/rodrigomcoelho/airflow-rust/commit/8d3b6dbb26827edcc37a7b8f8ae17fd193c24a0f))
* **api:** route queued asset events natively ([#183](https://github.com/rodrigomcoelho/airflow-rust/issues/183)) ([4f631ac](https://github.com/rodrigomcoelho/airflow-rust/commit/4f631ac88521009cb5dba66d68952f08570b9980))
* **api:** route team-aware Rust UI writes through REST ([#202](https://github.com/rodrigomcoelho/airflow-rust/issues/202)) ([64fc02a](https://github.com/rodrigomcoelho/airflow-rust/commit/64fc02ac59f074bc7c25fd2c98415d6edeab8c36))
* **api:** scope admin reads by team with /ui/teams ([#165](https://github.com/rodrigomcoelho/airflow-rust/issues/165)) ([beec162](https://github.com/rodrigomcoelho/airflow-rust/commit/beec162c95e600aba6206f8e0f387c656f5d3ffc))
* **api:** scope admin, asset, XCom and HITL writes by team ([#197](https://github.com/rodrigomcoelho/airflow-rust/issues/197)) ([564f6f6](https://github.com/rodrigomcoelho/airflow-rust/commit/564f6f65cc4e151e7163d4c6e24f75ec5a328537))
* **api:** scope Dag runs, task instances and backfills by team ([#180](https://github.com/rodrigomcoelho/airflow-rust/issues/180)) ([d390b3c](https://github.com/rodrigomcoelho/airflow-rust/commit/d390b3c47cb58a44e02c4dfcdfa25374427e9442))
* **api:** scope Dag, run, task instance and backfill writes by team ([#192](https://github.com/rodrigomcoelho/airflow-rust/issues/192)) ([e00e4ea](https://github.com/rodrigomcoelho/airflow-rust/commit/e00e4ea1a4a0e03904f88a511b13178cfc272483))
* **api:** scope graph, grid and dependency reads by team ([#189](https://github.com/rodrigomcoelho/airflow-rust/issues/189)) ([6766e40](https://github.com/rodrigomcoelho/airflow-rust/commit/6766e40f62e44613ee97061b8210e7bc71ca1162))
* **api:** scope native Dags reads by team ([#168](https://github.com/rodrigomcoelho/airflow-rust/issues/168)) ([91f68b2](https://github.com/rodrigomcoelho/airflow-rust/commit/91f68b250bf58cf3cd9df6720b1b1b301a1ce489))
* **api:** scope system reads and dashboard by team ([#174](https://github.com/rodrigomcoelho/airflow-rust/issues/174)) ([cc50160](https://github.com/rodrigomcoelho/airflow-rust/commit/cc50160017c3f93ee19de5dffc74f435417a8d3c))
* **api:** scope XComs, HITL, event logs and deadlines by team ([#185](https://github.com/rodrigomcoelho/airflow-rust/issues/185)) ([28bd4e6](https://github.com/rodrigomcoelho/airflow-rust/commit/28bd4e69f7d4b032b7b9627cba722dd70f531ce6))
* **api:** serve /execution/* from the native Execution API ([#175](https://github.com/rodrigomcoelho/airflow-rust/issues/175)) ([8a9e74a](https://github.com/rodrigomcoelho/airflow-rust/commit/8a9e74a91d4e67f12f83f01ea6f058839a154e15))
* **api:** serve multi-team bulk writes and clears natively ([#204](https://github.com/rodrigomcoelho/airflow-rust/issues/204)) ([a93c8a1](https://github.com/rodrigomcoelho/airflow-rust/commit/a93c8a1641d7824feecc478f6d4554d3447b9149))
* **api:** support task log continuation tokens and scoped external log URLs ([#171](https://github.com/rodrigomcoelho/airflow-rust/issues/171)) ([8886cbd](https://github.com/rodrigomcoelho/airflow-rust/commit/8886cbd72319b40e60b6fb14a501b3e22cfc66f0))
* **auth:** authorize SimpleAuthManager roles on the REST routes ([#151](https://github.com/rodrigomcoelho/airflow-rust/issues/151)) ([44ed786](https://github.com/rodrigomcoelho/airflow-rust/commit/44ed786750166aa13ed00761752e36a870ae78ef))
* **auth:** log in natively with SimpleAuthManager ([#144](https://github.com/rodrigomcoelho/airflow-rust/issues/144)) ([0aa9949](https://github.com/rodrigomcoelho/airflow-rust/commit/0aa99496fed1b1a3a6758b09b96215aaff5d438a))
* **dags:** fill loop metadata on task instance reads ([#138](https://github.com/rodrigomcoelho/airflow-rust/issues/138)) ([92e61e7](https://github.com/rodrigomcoelho/airflow-rust/commit/92e61e7463f11f9b206c2f1283e19bf073699549))
* **dags:** resolve dynamic task regions natively ([#134](https://github.com/rodrigomcoelho/airflow-rust/issues/134)) ([b43620b](https://github.com/rodrigomcoelho/airflow-rust/commit/b43620b6547189ecba3594eed2aeeecfd2ecf0fb))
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
* **ui:** add asset partitions tab ([#195](https://github.com/rodrigomcoelho/airflow-rust/issues/195)) ([2a24081](https://github.com/rodrigomcoelho/airflow-rust/commit/2a24081a161c4c5523e5ea8618fde478096a825f))
* **ui:** add team columns and filters to list pages ([#200](https://github.com/rodrigomcoelho/airflow-rust/issues/200)) ([4394123](https://github.com/rodrigomcoelho/airflow-rust/commit/43941238efa7bb14dfcdb6450037f5730826e1bc))
* **ui:** add team selector to admin forms ([#206](https://github.com/rodrigomcoelho/airflow-rust/issues/206)) ([0f2aefd](https://github.com/rodrigomcoelho/airflow-rust/commit/0f2aefda4e6021041e221bd89dc6a14f3611da89))
* **ui:** add the asset detail page and state store (RT-23) ([#71](https://github.com/rodrigomcoelho/airflow-rust/issues/71)) ([8d2371f](https://github.com/rodrigomcoelho/airflow-rust/commit/8d2371f123f5b2e1f9361292b25cb13461702523))
* **ui:** authorize UI server functions for SimpleAuthManager roles ([#164](https://github.com/rodrigomcoelho/airflow-rust/issues/164)) ([5d23c88](https://github.com/rodrigomcoelho/airflow-rust/commit/5d23c882f486f2625c2476e45d7badcf92796d84))
* **ui:** close the shell, URL contract and fullstack foundation units ([#59](https://github.com/rodrigomcoelho/airflow-rust/issues/59)) ([ced6575](https://github.com/rodrigomcoelho/airflow-rust/commit/ced65759a833b435cdb45703b057de1f20582fe2))
* **ui:** complete asset, plugin and shell surfaces ([#194](https://github.com/rodrigomcoelho/airflow-rust/issues/194)) ([544ae86](https://github.com/rodrigomcoelho/airflow-rust/commit/544ae86eeeea345c7da5f4853d15c3726c7e9b79))
* **ui:** default [rust_ui] mode to rust ([#184](https://github.com/rodrigomcoelho/airflow-rust/issues/184)) ([e81cde6](https://github.com/rodrigomcoelho/airflow-rust/commit/e81cde6f2c009c4c394b1bc3eb611375e609ad8d))
* **ui:** filter native UI reads by the caller Dag grants ([#159](https://github.com/rodrigomcoelho/airflow-rust/issues/159)) ([a829f35](https://github.com/rodrigomcoelho/airflow-rust/commit/a829f350da74969f8003cc796818a433153cdda9))
* **ui:** mount a global toaster and show the token error as a toast ([#129](https://github.com/rodrigomcoelho/airflow-rust/issues/129)) ([854cd86](https://github.com/rodrigomcoelho/airflow-rust/commit/854cd8621b3007c67061fbe343adf9822dbdb694))
* **ui:** own the Dag family shell, overview, tasks and details routes ([#82](https://github.com/rodrigomcoelho/airflow-rust/issues/82)) ([3e41d50](https://github.com/rodrigomcoelho/airflow-rust/commit/3e41d50fa1754be83bafc4121a0027ee6f21a3cd))
* **ui:** own the mapped task instance routes (RT-19) ([#85](https://github.com/rodrigomcoelho/airflow-rust/issues/85)) ([32f6543](https://github.com/rodrigomcoelho/airflow-rust/commit/32f654324bfdd862aa62e865135e54d03bd8d705))
* **ui:** port the aggregate mapped task details tab ([#115](https://github.com/rodrigomcoelho/airflow-rust/issues/115)) ([678ad10](https://github.com/rodrigomcoelho/airflow-rust/commit/678ad100567b22ee83c339bd4a507733a650751e))
* **ui:** port the asset, task and task group plugin tabs ([#102](https://github.com/rodrigomcoelho/airflow-rust/issues/102)) ([71c6324](https://github.com/rodrigomcoelho/airflow-rust/commit/71c63244e5174f15c182209b8729f129d53d75a5))
* **ui:** port the catch-all error page (RT-34) ([#61](https://github.com/rodrigomcoelho/airflow-rust/issues/61)) ([fc12cec](https://github.com/rodrigomcoelho/airflow-rust/commit/fc12cec916e2143374fa889c96efbcb644f711e7))
* **ui:** port the Dag backfills tab and detail (RT-09) ([#68](https://github.com/rodrigomcoelho/airflow-rust/issues/68)) ([d8e567f](https://github.com/rodrigomcoelho/airflow-rust/commit/d8e567feeba5dfa060c1c0b93a3a6185da202f69))
* **ui:** port the Dag bundles list and detail pages ([#63](https://github.com/rodrigomcoelho/airflow-rust/issues/63)) ([6133107](https://github.com/rodrigomcoelho/airflow-rust/commit/613310726a2832764bccd708fabe4b6eea271e4e))
* **ui:** port the Dag calendar tab (RT-08) ([#72](https://github.com/rodrigomcoelho/airflow-rust/issues/72)) ([4b5d1ac](https://github.com/rodrigomcoelho/airflow-rust/commit/4b5d1accadf87b35e4b26cd035a91ad42cbecff7))
* **ui:** port the Dag Events tab ([#99](https://github.com/rodrigomcoelho/airflow-rust/issues/99)) ([0922c15](https://github.com/rodrigomcoelho/airflow-rust/commit/0922c15da1aa28aeffadab313cb64d70b324008b))
* **ui:** port the Dag run detail family (RT-12) ([#66](https://github.com/rodrigomcoelho/airflow-rust/issues/66)) ([ba8a76b](https://github.com/rodrigomcoelho/airflow-rust/commit/ba8a76b24e3e25ab7e4fa4ba2b6affffdb52a8f5))
* **ui:** port the Dag Runs and Events tabs ([#96](https://github.com/rodrigomcoelho/airflow-rust/issues/96)) ([4ba37c5](https://github.com/rodrigomcoelho/airflow-rust/commit/4ba37c564b99f2c817f38633e0d5ff52191f7935))
* **ui:** port the global XCom list page (RT-30) ([#87](https://github.com/rodrigomcoelho/airflow-rust/issues/87)) ([e5132cd](https://github.com/rodrigomcoelho/airflow-rust/commit/e5132cdec10e1a9276c28a26fa3c5392613c22e5))
* **ui:** port the HITL review modal and the Dag and run Required Actions tabs ([#103](https://github.com/rodrigomcoelho/airflow-rust/issues/103)) ([13f2ab2](https://github.com/rodrigomcoelho/airflow-rust/commit/13f2ab26402e83f2e25ace9238a6261776967c00))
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
* **ui:** render multi-team UI natively under SimpleAuthManager ([#207](https://github.com/rodrigomcoelho/airflow-rust/issues/207)) ([9095b94](https://github.com/rodrigomcoelho/airflow-rust/commit/9095b94eabb55eeaf075a9630b65298b33f5d973))
* **ui:** render plugin pages at /plugin/:page/* ([#70](https://github.com/rodrigomcoelho/airflow-rust/issues/70)) ([abe633a](https://github.com/rodrigomcoelho/airflow-rust/commit/abe633a0aaebdc0db24b6baef4efbcc32140f063))
* **ui:** render the Dag and run plugin tabs in Dioxus ([#90](https://github.com/rodrigomcoelho/airflow-rust/issues/90)) ([07172ad](https://github.com/rodrigomcoelho/airflow-rust/commit/07172adf50b6bc4fbfab0a108791ab675fdc1c7f))
* **ui:** scope required actions to the mapped task instance index ([#114](https://github.com/rodrigomcoelho/airflow-rust/issues/114)) ([502d742](https://github.com/rodrigomcoelho/airflow-rust/commit/502d742ef606a330967a9eab8f8309ee395c9bd0))
* **ui:** serve multi-team Dags server functions natively ([#177](https://github.com/rodrigomcoelho/airflow-rust/issues/177)) ([ebc5a0f](https://github.com/rodrigomcoelho/airflow-rust/commit/ebc5a0f67687d306eb51f8482458802b01363569))
* **ui:** serve the Rust UI under a non-root base_url ([#148](https://github.com/rodrigomcoelho/airflow-rust/issues/148)) ([a8690c5](https://github.com/rodrigomcoelho/airflow-rust/commit/a8690c5c93f194ceff47d144753d5841b6ff5f78))
* **ui:** show teams on detail pages and popovers ([#203](https://github.com/rodrigomcoelho/airflow-rust/issues/203)) ([10a5071](https://github.com/rodrigomcoelho/airflow-rust/commit/10a5071d89cfc2cbb51c78a4a48b070c4751b7c1))


### Bug Fixes

* **api-server:** keep native data off when core.multi_team is on ([#137](https://github.com/rodrigomcoelho/airflow-rust/issues/137)) ([015e583](https://github.com/rodrigomcoelho/airflow-rust/commit/015e5836302673ebdae280130f6fad051b1217ee))
* **api:** accept region coordinates on task instance try reads ([#131](https://github.com/rodrigomcoelho/airflow-rust/issues/131)) ([c4b2b8e](https://github.com/rodrigomcoelho/airflow-rust/commit/c4b2b8e71379d0094f1132c281dc4410cf550fa9))
* **api:** decode default_args in the Dag details ([#154](https://github.com/rodrigomcoelho/airflow-rust/issues/154)) ([21dc194](https://github.com/rodrigomcoelho/airflow-rust/commit/21dc194ce8bd42371333b1fc546bc87f89a8ffb8))
* **api:** enforce XCom, DagRun state and asset event edge cases ([#198](https://github.com/rodrigomcoelho/airflow-rust/issues/198)) ([3125fd7](https://github.com/rodrigomcoelho/airflow-rust/commit/3125fd7d1f8b82a752f7274b502bfab435b598c5))
* **api:** hide unreadable Dags in asset detail and queued events ([#145](https://github.com/rodrigomcoelho/airflow-rust/issues/145)) ([102b0ce](https://github.com/rodrigomcoelho/airflow-rust/commit/102b0cec98afbc19d02b1d348bc7839ebc1d4c09))
* **api:** match task instance detail fields and validation errors ([#127](https://github.com/rodrigomcoelho/airflow-rust/issues/127)) ([97871f9](https://github.com/rodrigomcoelho/airflow-rust/commit/97871f95895c4f1b785c3fe2dba73d53aa25af3d))
* **api:** route requests under a non-root base_url ([#136](https://github.com/rodrigomcoelho/airflow-rust/issues/136)) ([18f623d](https://github.com/rodrigomcoelho/airflow-rust/commit/18f623d0fc07af0ad934a0bda50eeaee4d2bc465))
* **api:** validate connection tests and keep secrets masked ([#196](https://github.com/rodrigomcoelho/airflow-rust/issues/196)) ([acd6c9f](https://github.com/rodrigomcoelho/airflow-rust/commit/acd6c9f1fd50ec9d28794ec062747abf134bbac5))
* **api:** validate credentials before restricted-Dag proxy prechecks ([#176](https://github.com/rodrigomcoelho/airflow-rust/issues/176)) ([1610595](https://github.com/rodrigomcoelho/airflow-rust/commit/1610595862d311b0c4e4d2a911e04da52f083b65))
* **auth:** answer refused tokens like Airflow 3.4.0 ([#155](https://github.com/rodrigomcoelho/airflow-rust/issues/155)) ([ae52c24](https://github.com/rodrigomcoelho/airflow-rust/commit/ae52c24ba6afbf36d6bdb52b280174547a783a72))
* **auth:** give Dag bundles their own read permission ([#201](https://github.com/rodrigomcoelho/airflow-rust/issues/201)) ([6cfe33c](https://github.com/rodrigomcoelho/airflow-rust/commit/6cfe33caea92e54932a30f4c2028bbc967f90674))
* **auth:** harden session cookies and login redirects ([#187](https://github.com/rodrigomcoelho/airflow-rust/issues/187)) ([7996ab9](https://github.com/rodrigomcoelho/airflow-rust/commit/7996ab986e07e05561ea8ccdd19786b07cb0fb15))
* **auth:** keep JWT refresh resilient and preserve extra cookies ([#190](https://github.com/rodrigomcoelho/airflow-rust/issues/190)) ([9b3e3fe](https://github.com/rodrigomcoelho/airflow-rust/commit/9b3e3fe505b2fc9f68c6ea0e26a3a0864ec20ca8))
* **auth:** refuse deactivated accounts and clear bad cookies like Airflow 3.4.0 ([#160](https://github.com/rodrigomcoelho/airflow-rust/issues/160)) ([a6efeb1](https://github.com/rodrigomcoelho/airflow-rust/commit/a6efeb15a3fd98efad3aca3bcc4d5dc145de5e10))
* **auth:** require task instance read on HITL reads and validate answers ([#193](https://github.com/rodrigomcoelho/airflow-rust/issues/193)) ([e0bb6ef](https://github.com/rodrigomcoelho/airflow-rust/commit/e0bb6ef63b9f3d748d51e8285913d87aaef58508))
* **conn:** accept port in native connection writes ([#173](https://github.com/rodrigomcoelho/airflow-rust/issues/173)) ([372d5a2](https://github.com/rodrigomcoelho/airflow-rust/commit/372d5a22f122b96c8435c2b192cfd6ff5b31a222))
* **dags:** apply SDK task defaults and display names in task reads ([#125](https://github.com/rodrigomcoelho/airflow-rust/issues/125)) ([4fffc41](https://github.com/rodrigomcoelho/airflow-rust/commit/4fffc41051539bb18ea40d7c2c7fb17ca5078111))
* **dags:** read task instances by region coordinates ([#128](https://github.com/rodrigomcoelho/airflow-rust/issues/128)) ([19a76d9](https://github.com/rodrigomcoelho/airflow-rust/commit/19a76d9c9a10a3bfc9738c5413a28be5e3ead817))
* **harness:** stop only this checkout's front door between runs ([#161](https://github.com/rodrigomcoelho/airflow-rust/issues/161)) ([a1f2459](https://github.com/rodrigomcoelho/airflow-rust/commit/a1f245991a8d451610ba0bb79c0eec4c04a907a6))
* make the workspace pass rustfmt and clippy -D warnings ([#54](https://github.com/rodrigomcoelho/airflow-rust/issues/54)) ([b295385](https://github.com/rodrigomcoelho/airflow-rust/commit/b295385ccbb69d88e37e408cccdebb199efe0baf))
* **scheduler:** honor only_idle and serialize per bundle version ([#167](https://github.com/rodrigomcoelho/airflow-rust/issues/167)) ([095a425](https://github.com/rodrigomcoelho/airflow-rust/commit/095a425182e83452414ec30c66b2622d56c73d83))
* **triggerer:** encrypt legacy trigger kwargs and clean null-state triggers ([#170](https://github.com/rodrigomcoelho/airflow-rust/issues/170)) ([2a1635b](https://github.com/rodrigomcoelho/airflow-rust/commit/2a1635bc506097a180c46f13960e173865f14c6c))
* **ui-kit:** finish the Chakra surface and overlay recipes ([d7d7a2b](https://github.com/rodrigomcoelho/airflow-rust/commit/d7d7a2bba3e0d581920532809dfcfe3766430acc))
* **ui-kit:** make component boxes independent of the global reset ([53aa561](https://github.com/rodrigomcoelho/airflow-rust/commit/53aa56172fd342114c946bef9661b6b32e64b3d8))
* **ui-parity:** pin the RT-11 details label column in both captures ([#92](https://github.com/rodrigomcoelho/airflow-rust/issues/92)) ([5b3ccbd](https://github.com/rodrigomcoelho/airflow-rust/commit/5b3ccbd766c4672ff7b7c8cafc52eec08900f17c))
* **ui:** add the Dag header actions and the run-type legend button ([#74](https://github.com/rodrigomcoelho/airflow-rust/issues/74)) ([532064a](https://github.com/rodrigomcoelho/airflow-rust/commit/532064abd60c468aa5a1758589b5290c434624de))
* **ui:** align Dag list filters and navigation with 3.4.1 ([#205](https://github.com/rodrigomcoelho/airflow-rust/issues/205)) ([fa6bb77](https://github.com/rodrigomcoelho/airflow-rust/commit/fa6bb776eadd3712b1924d3561c0e17f48e04e48))
* **ui:** align run, task and graph interactions ([#191](https://github.com/rodrigomcoelho/airflow-rust/issues/191)) ([a7f3c3c](https://github.com/rodrigomcoelho/airflow-rust/commit/a7f3c3cc68ad451c54995e54872718282dc54485))
* **ui:** align the shared detail shell and grid with the reference ([#69](https://github.com/rodrigomcoelho/airflow-rust/issues/69)) ([ef6c586](https://github.com/rodrigomcoelho/airflow-rust/commit/ef6c58644096cb814eff3f6fe01bf31038b8ab8d))
* **ui:** align the shared detail shell crumbs, toolbar and icons ([#80](https://github.com/rodrigomcoelho/airflow-rust/issues/80)) ([0de19bc](https://github.com/rodrigomcoelho/airflow-rust/commit/0de19bc127b32cb72f3eb38ab332ade6ec10063c))
* **ui:** answer a missing or split task log like 3.4.0 ([#153](https://github.com/rodrigomcoelho/airflow-rust/issues/153)) ([e3eb875](https://github.com/rodrigomcoelho/airflow-rust/commit/e3eb8753d82e01a01d09e392bf9e60916c912229))
* **ui:** answer unauthenticated pages and /ui paths natively in rust mode ([#139](https://github.com/rodrigomcoelho/airflow-rust/issues/139)) ([2d7e6a1](https://github.com/rodrigomcoelho/airflow-rust/commit/2d7e6a1b60c4ee5e5c41877b666e0ba77cabaa24))
* **ui:** check per-Dag grants in the Dag mutations ([#149](https://github.com/rodrigomcoelho/airflow-rust/issues/149)) ([244caef](https://github.com/rodrigomcoelho/airflow-rust/commit/244caefe810c51d6a759607dad9bbe7dc55362aa))
* **ui:** check the Dag and sub-resource grants in single Dag reads ([#147](https://github.com/rodrigomcoelho/airflow-rust/issues/147)) ([4e03a76](https://github.com/rodrigomcoelho/airflow-rust/commit/4e03a767a17314b2ce3f315ddea931b2514cb207))
* **ui:** compare the asset detail graph without a mask ([#116](https://github.com/rodrigomcoelho/airflow-rust/issues/116)) ([ae9d698](https://github.com/rodrigomcoelho/airflow-rust/commit/ae9d6980c619935c013b0d8049a4b3a35586d986))
* **ui:** compare the detail chrome on the mapped, plugin and HITL routes ([#105](https://github.com/rodrigomcoelho/airflow-rust/issues/105)) ([e9f75a8](https://github.com/rodrigomcoelho/airflow-rust/commit/e9f75a87a17bdbaf94d40a722ec92a6aee3d2144))
* **ui:** evaluate plugin applies_to with the full context on task pages ([#110](https://github.com/rodrigomcoelho/airflow-rust/issues/110)) ([5edcd3c](https://github.com/rodrigomcoelho/airflow-rust/commit/5edcd3ca32bbd631f74fb895b58115f1d8834869))
* **ui:** keep region coordinates on mapped task instance pages ([#123](https://github.com/rodrigomcoelho/airflow-rust/issues/123)) ([4c65cc5](https://github.com/rodrigomcoelho/airflow-rust/commit/4c65cc56da189aaafb6026031ff0e98cdb153d80))
* **ui:** keep the server time range when the overviews hydrate ([#163](https://github.com/rodrigomcoelho/airflow-rust/issues/163)) ([e32e560](https://github.com/rodrigomcoelho/airflow-rust/commit/e32e5600b22bdfd7a840c6bec188a33b61fcebb8))
* **ui:** keep the task instance tab strip within its width in German ([#113](https://github.com/rodrigomcoelho/airflow-rust/issues/113)) ([d79a15b](https://github.com/rodrigomcoelho/airflow-rust/commit/d79a15bbc2f9674c9cfb7310cbc1a134e9f83ddf))
* **ui:** localize duration units and prove translated parity in ar and de ([#108](https://github.com/rodrigomcoelho/airflow-rust/issues/108)) ([0c59169](https://github.com/rodrigomcoelho/airflow-rust/commit/0c59169271d2a61e2883382e139960bcc703b338))
* **ui:** localize relative times through ICU4X ([#111](https://github.com/rodrigomcoelho/airflow-rust/issues/111)) ([83347dc](https://github.com/rodrigomcoelho/airflow-rust/commit/83347dc11c64a47169e6668bfe0c5ca4da33e4d8))
* **ui:** match React for the detail breadcrumb, pause toggle, active tab and stat icons ([#104](https://github.com/rodrigomcoelho/airflow-rust/issues/104)) ([4102815](https://github.com/rodrigomcoelho/airflow-rust/commit/4102815b51e65c91b3e221f93669e4fa49e1d8dc))
* **ui:** match the run header progress and duration in German ([#120](https://github.com/rodrigomcoelho/airflow-rust/issues/120)) ([e81d3a6](https://github.com/rodrigomcoelho/airflow-rust/commit/e81d3a63043510bc85b08bc377e78bf9f5f12a72))
* **ui:** match the shared detail shell geometry to the reference ([#76](https://github.com/rodrigomcoelho/airflow-rust/issues/76)) ([abefd65](https://github.com/rodrigomcoelho/airflow-rust/commit/abefd6562728dacb60ddb7ec234a131a9c8d71df))
* **ui:** match the shared icon glyphs to the reference ([#83](https://github.com/rodrigomcoelho/airflow-rust/issues/83)) ([b95963a](https://github.com/rodrigomcoelho/airflow-rust/commit/b95963a6276e72a2cfe7eb419009ef21de05aa75))
* **ui:** own nested plugin paths on mapped task instances ([#122](https://github.com/rodrigomcoelho/airflow-rust/issues/122)) ([83de553](https://github.com/rodrigomcoelho/airflow-rust/commit/83de553c3bbcc42aa2785d97b9c4f5a254613b60))
* **ui:** polish the detail shell header, crumbs and group cells ([#79](https://github.com/rodrigomcoelho/airflow-rust/issues/79)) ([ea69321](https://github.com/rodrigomcoelho/airflow-rust/commit/ea69321e2847b03442c59b80131b95cbc74e9b7f))
* **ui:** prove the run required actions page in German and Arabic ([#121](https://github.com/rodrigomcoelho/airflow-rust/issues/121)) ([af09ef5](https://github.com/rodrigomcoelho/airflow-rust/commit/af09ef5e6a148e79c671a9c7d8a1989b3fdac9f2))
* **ui:** read archived tries and breadcrumb by region ([#130](https://github.com/rodrigomcoelho/airflow-rust/issues/130)) ([7d28d36](https://github.com/rodrigomcoelho/airflow-rust/commit/7d28d3670bd120f85b336dbe987d92c60e8152e5))
* **ui:** read the stored graph direction and lock the pause switch while saving ([#126](https://github.com/rodrigomcoelho/airflow-rust/issues/126)) ([f5833e7](https://github.com/rodrigomcoelho/airflow-rust/commit/f5833e7d9e41095b879ccf0a26d021e6a75e7ebf))
* **ui:** render the grid duration ticks as block text ([#73](https://github.com/rodrigomcoelho/airflow-rust/issues/73)) ([8947634](https://github.com/rodrigomcoelho/airflow-rust/commit/894763486059bc98df4e8d91deb47a9f5ed2e7ff))
* **ui:** scope asset and asset event reads to readable Dags ([#142](https://github.com/rodrigomcoelho/airflow-rust/issues/142)) ([d04a5cb](https://github.com/rodrigomcoelho/airflow-rust/commit/d04a5cba93f05c52221e131edf12a81d90cb568a))
* **ui:** scope audit log, import error and Dag source reads to readable Dags ([#140](https://github.com/rodrigomcoelho/airflow-rust/issues/140)) ([d1e504c](https://github.com/rodrigomcoelho/airflow-rust/commit/d1e504c1770a232159718191c5c115e378b34196))
* **ui:** scope the asset dependency graph to readable Dags ([#143](https://github.com/rodrigomcoelho/airflow-rust/issues/143)) ([931500a](https://github.com/rodrigomcoelho/airflow-rust/commit/931500a13f3c749a354818d7aeec37f1ae8ff451))
* **ui:** scope the Dag, HITL, deadline and job lists to readable Dags ([#152](https://github.com/rodrigomcoelho/airflow-rust/issues/152)) ([9289266](https://github.com/rodrigomcoelho/airflow-rust/commit/928926670d0e1662b4a4b86c34297f59ba006a6d))
* **ui:** serve the dialog focus-trap script in the dx build ([#106](https://github.com/rodrigomcoelho/airflow-rust/issues/106)) ([06e55fd](https://github.com/rodrigomcoelho/airflow-rust/commit/06e55fdeb878a2158e31ce825ae751c622f786bd))
* **ui:** translate table and filter labels ([#109](https://github.com/rodrigomcoelho/airflow-rust/issues/109)) ([fa11bc9](https://github.com/rodrigomcoelho/airflow-rust/commit/fa11bc9974c9a524b38c3e00982b853787724bd7))
* **ui:** use logical CSS properties and prove RTL parity in Arabic ([#107](https://github.com/rodrigomcoelho/airflow-rust/issues/107)) ([5045709](https://github.com/rodrigomcoelho/airflow-rust/commit/5045709f5e4b2c1dd82577776c129d3f734e20ac))
* **ui:** wait for a stable layout before each parity capture ([#88](https://github.com/rodrigomcoelho/airflow-rust/issues/88)) ([fd5319b](https://github.com/rodrigomcoelho/airflow-rust/commit/fd5319bc8a4c12a3b921f87c281298f0bd90a778))


### Refactors

* **ui:** build links through a base path helper ([#141](https://github.com/rodrigomcoelho/airflow-rust/issues/141)) ([c55d973](https://github.com/rodrigomcoelho/airflow-rust/commit/c55d973555b6eaa6f8bdc16b54d35a39e4a8b23a))
* **ui:** expose the scoped tables and the CodeTab for detail tabs ([#94](https://github.com/rodrigomcoelho/airflow-rust/issues/94)) ([6b668d3](https://github.com/rodrigomcoelho/airflow-rust/commit/6b668d30237ae71e74a025ef8da350858d76e6d5))
* **ui:** make shared page registration merge-friendly ([#53](https://github.com/rodrigomcoelho/airflow-rust/issues/53)) ([92024fc](https://github.com/rodrigomcoelho/airflow-rust/commit/92024fc15dcb10ce049abdc4f4952e18f09c4020))
* **ui:** move page toasts to the shell toaster ([#132](https://github.com/rodrigomcoelho/airflow-rust/issues/132)) ([798555f](https://github.com/rodrigomcoelho/airflow-rust/commit/798555f880d68424b47b472eb65053618365242e))


### Documentation

* add the Dioxus UI research ([c1ad029](https://github.com/rodrigomcoelho/airflow-rust/commit/c1ad0294967255f7535a95f72c576aa6463bb10c))
* audit runtime Python fallbacks and removal plan ([#169](https://github.com/rodrigomcoelho/airflow-rust/issues/169)) ([3e81fd2](https://github.com/rodrigomcoelho/airflow-rust/commit/3e81fd29ef062a2149e87492852b85ddd9cd773b))
* drop tooling references from the UI plan ([c525b0c](https://github.com/rodrigomcoelho/airflow-rust/commit/c525b0ca7d5c3e69344dfdf25db1be821a96cdc7))
* **map:** reconcile the UI foundation units with the code ([#89](https://github.com/rodrigomcoelho/airflow-rust/issues/89)) ([bd364ae](https://github.com/rodrigomcoelho/airflow-rust/commit/bd364ae9f0c09c9c619d6ad6d887dbc6195f1f67))
* record the Dioxus UI rewrite decisions ([05a44c6](https://github.com/rodrigomcoelho/airflow-rust/commit/05a44c6a63288acde02741604cb8c659987c3901))


### CI/CD

* build the image once per push and persist the UI build cache ([#56](https://github.com/rodrigomcoelho/airflow-rust/issues/56)) ([76bcbd1](https://github.com/rodrigomcoelho/airflow-rust/commit/76bcbd1896d1e00573949904f54839feb4501685))
* cancel superseded pull request runs ([#31](https://github.com/rodrigomcoelho/airflow-rust/issues/31)) ([8a3c966](https://github.com/rodrigomcoelho/airflow-rust/commit/8a3c966747702ea2245e386e53ceec11564b8093))
* compile the UI and the server in parallel, skip wasm-opt and shard route parity on pull requests ([#57](https://github.com/rodrigomcoelho/airflow-rust/issues/57)) ([1f07964](https://github.com/rodrigomcoelho/airflow-rust/commit/1f07964e747f679342a6b8bd20133107d8341d81))
* enforce rustfmt and clippy in CI ([#55](https://github.com/rodrigomcoelho/airflow-rust/issues/55)) ([7ee36e3](https://github.com/rodrigomcoelho/airflow-rust/commit/7ee36e3d27a2a25994a63dad2e72d184d5f25bd5))
* retry the artifact download of the test jobs ([#78](https://github.com/rodrigomcoelho/airflow-rust/issues/78)) ([0d59978](https://github.com/rodrigomcoelho/airflow-rust/commit/0d59978a9ef785e97f5d4a84c712ac973b2be473))
* run a prefixed parity smoke under /airflow ([#156](https://github.com/rodrigomcoelho/airflow-rust/issues/156)) ([cfafe3a](https://github.com/rodrigomcoelho/airflow-rust/commit/cfafe3ab4b54826030e94ddaa99ff0ed02b3772c))
* run the Rust test suite on every pull request ([#117](https://github.com/rodrigomcoelho/airflow-rust/issues/117)) ([13454f3](https://github.com/rodrigomcoelho/airflow-rust/commit/13454f3f6d3ca9da6531313e17556d581f0539b5))
* speed up pull request image builds with cargo-chef and a registry cache ([#48](https://github.com/rodrigomcoelho/airflow-rust/issues/48)) ([fb39395](https://github.com/rodrigomcoelho/airflow-rust/commit/fb39395ca54ec147a4b82019a589bc29522afb53))
* split UI route parity into four shards ([#135](https://github.com/rodrigomcoelho/airflow-rust/issues/135)) ([8789502](https://github.com/rodrigomcoelho/airflow-rust/commit/878950235ff97e1ccafa8a16df684bdf2ee8ef4b))


### Dependencies

* **reference:** move the Airflow reference pin to 3.4.1 ([#172](https://github.com/rodrigomcoelho/airflow-rust/issues/172)) ([45b5710](https://github.com/rodrigomcoelho/airflow-rust/commit/45b5710f8fe89b54618dd5ae28905cff19b9dcc5))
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
