-- The FAB auth-manager rows and the default pool a fresh `airflow db migrate` leaves behind.
-- Extracted from `crates/airflow-db/seed.sql` (the harness's canonical seed); the user rows stay out: the
-- init creates the admin with `airflow users create`. Loaded through the COPY protocol by
-- `airflow_db::port::migrate`.
COPY public.ab_permission (id, name) FROM stdin;
1	can_edit
2	can_read
3	can_delete
4	menu_access
5	can_create
\.

COPY public.ab_view_menu (id, name) FROM stdin;
1	DAGs
2	DAG Dependencies
3	DAG Code
4	DAG Runs
5	DAG Versions
6	DAG Warnings
7	Assets
8	Asset Aliases
9	Backfills
10	Cluster Activity
11	Pools
12	ImportError
13	Jobs
14	My Password
15	My Profile
16	SLA Misses
17	Task Instances
18	Task Logs
19	XComs
20	HITL Detail
21	Website
22	Browse
23	Documentation
24	Docs
25	Admin
26	Configurations
27	Connections
28	Plugins
29	Variables
30	Providers
31	Audit Logs
32	All Audit Logs
33	All Import Errors
34	All Reparses
35	Task Reschedules
36	Triggers
37	Passwords
38	Roles
39	FabIndexView
40	UtilView
41	SecurityApi
42	AuthDBView
43	Users
44	List Users
45	Security
46	List Roles
47	User Stats Chart
48	User's Statistics
49	Permissions
50	Actions
51	View Menus
52	Resources
53	Permission Views
54	Permission Pairs
55	DAG:child_dag
56	DAG Run:child_dag
57	DAG:example_branch_operator
58	DAG Run:example_branch_operator
59	DAG:example_python_decorator
60	DAG Run:example_python_decorator
61	DAG:example_python_operator
62	DAG Run:example_python_operator
63	DAG:example_external_task_marker_parent
64	DAG Run:example_external_task_marker_parent
65	DAG:example_external_task_marker_child
66	DAG Run:example_external_task_marker_child
67	DAG:example_sensor_decorator
68	DAG Run:example_sensor_decorator
69	DAG:example_measurement_correction_decorator
70	DAG Run:example_measurement_correction_decorator
71	DAG:example_trigger_controller_dag
72	DAG Run:example_trigger_controller_dag
73	DAG:example_sensors
74	DAG Run:example_sensors
75	DAG:example_branch_datetime_operator_3
76	DAG Run:example_branch_datetime_operator_3
77	DAG:example_branch_datetime_operator_2
78	DAG Run:example_branch_datetime_operator_2
79	DAG:example_branch_datetime_operator
80	DAG Run:example_branch_datetime_operator
81	DAG:example_bash_decorator
82	DAG Run:example_bash_decorator
83	DAG:example_short_circuit_decorator
84	DAG Run:example_short_circuit_decorator
85	DAG:example_weekday_branch_operator
86	DAG Run:example_weekday_branch_operator
87	DAG:example_short_circuit_operator
88	DAG Run:example_short_circuit_operator
89	DAG:example_branch_python_operator_decorator
90	DAG Run:example_branch_python_operator_decorator
91	DAG:example_measurement_correction_operator
92	DAG Run:example_measurement_correction_operator
93	DAG:latest_only
94	DAG Run:latest_only
95	DAG:example_external_task
96	DAG Run:example_external_task
97	DAG:example_hitl_operator
98	DAG Run:example_hitl_operator
99	DAG:example_bash_operator
100	DAG Run:example_bash_operator
101	DAG:example_analytics
102	DAG Run:example_analytics
103	DAG:tutorial_taskflow_api_virtualenv
104	DAG Run:tutorial_taskflow_api_virtualenv
105	DAG:example_failed_dag
106	DAG Run:example_failed_dag
107	DAG:example_nested_branch_dag
108	DAG Run:example_nested_branch_dag
109	DAG:example_task_state_store_async
110	DAG Run:example_task_state_store_async
111	DAG:example_task_group_decorator
112	DAG Run:example_task_group_decorator
113	DAG:tutorial_taskflow_api
114	DAG Run:tutorial_taskflow_api
115	DAG:example_xcom_args_with_operators
116	DAG Run:example_xcom_args_with_operators
117	DAG:example_xcom_args
118	DAG Run:example_xcom_args
119	DAG:example_setup_teardown_taskflow
120	DAG Run:example_setup_teardown_taskflow
121	DAG:partial_override_loop
122	DAG Run:partial_override_loop
123	DAG:mapped_task_loop
124	DAG Run:mapped_task_loop
125	DAG:fixed_task_loop
126	DAG Run:fixed_task_loop
127	DAG:refine_estimate
128	DAG Run:refine_estimate
129	DAG:example_dynamic_task_mapping
130	DAG Run:example_dynamic_task_mapping
131	DAG:example_task_group_mapping
132	DAG Run:example_task_group_mapping
133	DAG:example_task_mapping_second_order
134	DAG Run:example_task_mapping_second_order
135	DAG:team_ml_consumer
136	DAG Run:team_ml_consumer
137	DAG:team_analytics_producer
138	DAG Run:team_analytics_producer
139	DAG:asset_alias_example_alias_producer
140	DAG Run:asset_alias_example_alias_producer
141	DAG:asset_s3_bucket_consumer
142	DAG Run:asset_s3_bucket_consumer
143	DAG:asset_alias_example_alias_consumer
144	DAG Run:asset_alias_example_alias_consumer
145	DAG:asset_s3_bucket_producer
146	DAG Run:asset_s3_bucket_producer
147	DAG:example_asset_state_store_producer
148	DAG Run:example_asset_state_store_producer
149	DAG:example_asset_state_store_consumer
150	DAG Run:example_asset_state_store_consumer
151	DAG:example_task_group
152	DAG Run:example_task_group
153	DAG:example_dag_decorator
154	DAG Run:example_dag_decorator
155	DAG:example_passing_params_via_test_command
156	DAG Run:example_passing_params_via_test_command
157	DAG:example_task_state_store_mapped
158	DAG Run:example_task_state_store_mapped
159	DAG:tutorial_dag
160	DAG Run:tutorial_dag
161	DAG:example_workday_timetable
162	DAG Run:example_workday_timetable
163	DAG:example_kubernetes_executor
164	DAG Run:example_kubernetes_executor
165	DAG:example_time_delta_sensor_async
166	DAG Run:example_time_delta_sensor_async
167	DAG:example_skip_dag
168	DAG Run:example_skip_dag
169	DAG:example_asset_with_watchers
170	DAG Run:example_asset_with_watchers
171	DAG:example_branch_dop_operator_v3
172	DAG Run:example_branch_dop_operator_v3
173	DAG:example_params_ui_tutorial
174	DAG Run:example_params_ui_tutorial
175	DAG:example_retry_policy
176	DAG Run:example_retry_policy
177	DAG:example_simplest_dag
178	DAG Run:example_simplest_dag
179	DAG:tutorial_taskflow_templates
180	DAG Run:tutorial_taskflow_templates
181	DAG:example_branch_labels
182	DAG Run:example_branch_labels
183	DAG:tutorial
184	DAG Run:tutorial
185	DAG:asset_consumes_1_and_2
186	DAG Run:asset_consumes_1_and_2
187	DAG:conditional_asset_and_time_based_timetable
188	DAG Run:conditional_asset_and_time_based_timetable
189	DAG:asset_consumes_1
190	DAG Run:asset_consumes_1
191	DAG:asset_consumes_1_never_scheduled
192	DAG Run:asset_consumes_1_never_scheduled
193	DAG:asset_consumes_unknown_never_scheduled
194	DAG Run:asset_consumes_unknown_never_scheduled
195	DAG:consume_1_or_both_2_and_3_with_asset_expressions
196	DAG Run:consume_1_or_both_2_and_3_with_asset_expressions
197	DAG:asset_produces_2
198	DAG Run:asset_produces_2
199	DAG:asset_produces_1
200	DAG Run:asset_produces_1
201	DAG:consume_1_or_2_with_asset_expressions
202	DAG Run:consume_1_or_2_with_asset_expressions
203	DAG:consume_1_and_2_with_asset_expressions
204	DAG Run:consume_1_and_2_with_asset_expressions
205	DAG:tutorial_objectstorage
206	DAG Run:tutorial_objectstorage
207	DAG:latest_only_with_trigger
208	DAG Run:latest_only_with_trigger
209	DAG:example_custom_weight
210	DAG Run:example_custom_weight
211	DAG:asset1_producer
212	DAG Run:asset1_producer
213	DAG:asset2_producer
214	DAG Run:asset2_producer
215	DAG:consumes_asset_decorator
216	DAG Run:consumes_asset_decorator
217	DAG:read_asset_event_from_classic
218	DAG Run:read_asset_event_from_classic
219	DAG:read_asset_event
220	DAG Run:read_asset_event
221	DAG:example_deadline_alert
222	DAG Run:example_deadline_alert
223	DAG:example_display_name
224	DAG Run:example_display_name
225	DAG:example_task_state_store
226	DAG Run:example_task_state_store
227	DAG:example_xcom
228	DAG Run:example_xcom
229	DAG:example_dynamic_task_mapping_with_no_taskflow_operators
230	DAG Run:example_dynamic_task_mapping_with_no_taskflow_operators
231	DAG:example_setup_teardown
232	DAG Run:example_setup_teardown
233	DAG:asset_alias_example_alias_producer_with_no_taskflow
234	DAG Run:asset_alias_example_alias_producer_with_no_taskflow
235	DAG:asset_s3_bucket_consumer_with_no_taskflow
236	DAG Run:asset_s3_bucket_consumer_with_no_taskflow
237	DAG:asset_alias_example_alias_consumer_with_no_taskflow
238	DAG Run:asset_alias_example_alias_consumer_with_no_taskflow
239	DAG:asset_s3_bucket_producer_with_no_taskflow
240	DAG Run:asset_s3_bucket_producer_with_no_taskflow
241	DAG:regional_stats_breakdown
242	DAG Run:regional_stats_breakdown
243	DAG:daily_team_a_rollup
244	DAG Run:daily_team_a_rollup
245	DAG:clean_and_combine_player_stats
246	DAG Run:clean_and_combine_player_stats
247	DAG:multi_region_player_stats
248	DAG Run:multi_region_player_stats
249	DAG:trailing_week_inference
250	DAG Run:trailing_week_inference
251	DAG:scatter_live_region_to_segments
252	DAG Run:scatter_live_region_to_segments
253	DAG:ingest_team_a_player_stats
254	DAG Run:ingest_team_a_player_stats
255	DAG:team_b_player_stats
256	DAG Run:team_b_player_stats
257	DAG:ingest_regional_sales
258	DAG Run:ingest_regional_sales
259	DAG:aggregate_regional_sales
260	DAG Run:aggregate_regional_sales
261	DAG:daily_inference
262	DAG Run:daily_inference
263	DAG:segment_region_stats_rollup
264	DAG Run:segment_region_stats_rollup
265	DAG:train_weekly_model
266	DAG Run:train_weekly_model
267	DAG:live_region_player_stats
268	DAG Run:live_region_player_stats
269	DAG:summarize_live_region_stats
270	DAG Run:summarize_live_region_stats
271	DAG:ingest_region_stats
272	DAG Run:ingest_region_stats
273	DAG:compute_player_odds
274	DAG Run:compute_player_odds
275	DAG:player_odds_quality_check_wont_ever_to_trigger
276	DAG Run:player_odds_quality_check_wont_ever_to_trigger
277	DAG:team_c_player_stats
278	DAG Run:team_c_player_stats
279	DAG:monthly_team_a_rollup
280	DAG Run:monthly_team_a_rollup
281	DAG:segment_region_stats_early_rollup
282	DAG Run:segment_region_stats_early_rollup
283	DAG:asset_with_extra_by_yield
284	DAG Run:asset_with_extra_by_yield
285	DAG:asset_with_extra_by_context
286	DAG Run:asset_with_extra_by_context
287	DAG:asset_with_extra_from_classic_operator
288	DAG Run:asset_with_extra_from_classic_operator
289	DAG:example_complex
290	DAG Run:example_complex
291	DAG:example_trigger_target_dag
292	DAG Run:example_trigger_target_dag
293	DAG:example_local_kubernetes_executor
294	DAG Run:example_local_kubernetes_executor
295	DAG:example_params_trigger_ui
296	DAG Run:example_params_trigger_ui
297	DAG:canary
298	DAG Run:canary
299	Dag Bundles
\.

COPY public.ab_permission_view (id, permission_id, view_menu_id) FROM stdin;
1	1	1
2	2	1
3	3	1
4	2	2
5	2	3
6	2	4
7	2	5
8	2	6
9	2	7
10	2	8
11	2	9
12	2	10
13	2	11
14	2	12
15	2	13
16	2	14
17	1	14
18	2	15
19	1	15
20	2	16
21	2	17
22	2	18
23	2	19
24	2	20
25	2	21
26	4	22
27	4	1
28	4	2
29	4	4
30	4	7
31	4	10
32	4	23
33	4	24
34	4	13
35	4	16
36	4	17
37	5	17
38	1	17
39	3	17
40	5	4
41	1	4
42	3	4
43	1	20
44	5	7
45	4	25
46	4	26
47	4	27
48	4	11
49	4	28
50	4	29
51	4	30
52	4	19
53	4	20
54	2	26
55	5	27
56	2	27
57	1	27
58	3	27
59	5	11
60	1	11
61	3	11
62	2	28
63	2	30
64	5	29
65	2	29
66	1	29
67	3	29
68	5	19
69	1	19
70	3	19
71	1	7
72	3	7
73	5	9
74	1	9
75	3	9
76	2	31
77	4	31
78	2	32
79	2	33
80	2	34
81	2	35
82	4	35
83	2	36
84	4	36
85	2	37
86	1	37
87	2	38
88	1	38
89	5	43
90	2	43
91	1	43
92	3	43
93	4	44
94	4	45
95	5	38
96	3	38
97	4	46
98	2	47
99	4	48
100	2	49
101	4	50
102	2	51
103	4	52
104	2	53
105	4	54
106	1	55
107	2	55
108	3	55
109	2	56
110	5	56
111	3	56
112	4	56
113	1	57
114	2	57
115	3	57
116	2	58
117	5	58
118	3	58
119	4	58
120	1	59
121	2	59
122	3	59
123	2	60
124	5	60
125	3	60
126	4	60
127	1	61
128	2	61
129	3	61
130	2	62
131	5	62
132	3	62
133	4	62
134	1	63
135	2	63
136	3	63
137	2	64
138	5	64
139	3	64
140	4	64
141	1	65
142	2	65
143	3	65
144	2	66
145	5	66
146	3	66
147	4	66
148	1	67
149	2	67
150	3	67
151	2	68
152	5	68
153	3	68
154	4	68
155	1	69
156	2	69
157	3	69
158	2	70
159	5	70
160	3	70
161	4	70
162	1	71
163	2	71
164	3	71
165	2	72
166	5	72
167	3	72
168	4	72
169	1	73
170	2	73
171	3	73
172	2	74
173	5	74
174	3	74
175	4	74
176	1	75
177	2	75
178	3	75
179	2	76
180	5	76
181	3	76
182	4	76
183	1	77
184	2	77
185	3	77
186	2	78
187	5	78
188	3	78
189	4	78
190	1	79
191	2	79
192	3	79
193	2	80
194	5	80
195	3	80
196	4	80
197	1	81
198	2	81
199	3	81
200	2	82
201	5	82
202	3	82
203	4	82
204	1	83
205	2	83
206	3	83
207	2	84
208	5	84
209	3	84
210	4	84
211	1	85
212	2	85
213	3	85
214	2	86
215	5	86
216	3	86
217	4	86
218	1	87
219	2	87
220	3	87
221	2	88
222	5	88
223	3	88
224	4	88
225	1	89
226	2	89
227	3	89
228	2	90
229	5	90
230	3	90
231	4	90
232	1	91
233	2	91
234	3	91
235	2	92
236	5	92
237	3	92
238	4	92
239	1	93
240	2	93
241	3	93
242	2	94
243	5	94
244	3	94
245	4	94
246	1	95
247	2	95
248	3	95
249	2	96
250	5	96
251	3	96
252	4	96
253	1	97
254	2	97
255	3	97
256	2	98
257	5	98
258	3	98
259	4	98
260	1	99
261	2	99
262	3	99
263	2	100
264	5	100
265	3	100
266	4	100
267	1	101
268	2	101
269	3	101
270	2	102
271	5	102
272	3	102
273	4	102
274	1	103
275	2	103
276	3	103
277	2	104
278	5	104
279	3	104
280	4	104
281	1	105
282	2	105
283	3	105
284	2	106
285	5	106
286	3	106
287	4	106
288	1	107
289	2	107
290	3	107
291	2	108
292	5	108
293	3	108
294	4	108
295	1	109
296	2	109
297	3	109
298	2	110
299	5	110
300	3	110
301	4	110
302	1	111
303	2	111
304	3	111
305	2	112
306	5	112
307	3	112
308	4	112
309	1	113
310	2	113
311	3	113
312	2	114
313	5	114
314	3	114
315	4	114
316	1	115
317	2	115
318	3	115
319	2	116
320	5	116
321	3	116
322	4	116
323	1	117
324	2	117
325	3	117
326	2	118
327	5	118
328	3	118
329	4	118
330	1	119
331	2	119
332	3	119
333	2	120
334	5	120
335	3	120
336	4	120
337	1	121
338	2	121
339	3	121
340	2	122
341	5	122
342	3	122
343	4	122
344	1	123
345	2	123
346	3	123
347	2	124
348	5	124
349	3	124
350	4	124
351	1	125
352	2	125
353	3	125
354	2	126
355	5	126
356	3	126
357	4	126
358	1	127
359	2	127
360	3	127
361	2	128
362	5	128
363	3	128
364	4	128
365	1	129
366	2	129
367	3	129
368	2	130
369	5	130
370	3	130
371	4	130
372	1	131
373	2	131
374	3	131
375	2	132
376	5	132
377	3	132
378	4	132
379	1	133
380	2	133
381	3	133
382	2	134
383	5	134
384	3	134
385	4	134
386	1	135
387	2	135
388	3	135
389	2	136
390	5	136
391	3	136
392	4	136
393	1	137
394	2	137
395	3	137
396	2	138
397	5	138
398	3	138
399	4	138
400	1	139
401	2	139
402	3	139
403	2	140
404	5	140
405	3	140
406	4	140
407	1	141
408	2	141
409	3	141
410	2	142
411	5	142
412	3	142
413	4	142
414	1	143
415	2	143
416	3	143
417	2	144
418	5	144
419	3	144
420	4	144
421	1	145
422	2	145
423	3	145
424	2	146
425	5	146
426	3	146
427	4	146
428	1	147
429	2	147
430	3	147
431	2	148
432	5	148
433	3	148
434	4	148
435	1	149
436	2	149
437	3	149
438	2	150
439	5	150
440	3	150
441	4	150
442	1	151
443	2	151
444	3	151
445	2	152
446	5	152
447	3	152
448	4	152
449	1	153
450	2	153
451	3	153
452	2	154
453	5	154
454	3	154
455	4	154
456	1	155
457	2	155
458	3	155
459	2	156
460	5	156
461	3	156
462	4	156
463	1	157
464	2	157
465	3	157
466	2	158
467	5	158
468	3	158
469	4	158
470	1	159
471	2	159
472	3	159
473	2	160
474	5	160
475	3	160
476	4	160
477	1	161
478	2	161
479	3	161
480	2	162
481	5	162
482	3	162
483	4	162
484	1	163
485	2	163
486	3	163
487	2	164
488	5	164
489	3	164
490	4	164
491	1	165
492	2	165
493	3	165
494	2	166
495	5	166
496	3	166
497	4	166
498	1	167
499	2	167
500	3	167
501	2	168
502	5	168
503	3	168
504	4	168
505	1	169
506	2	169
507	3	169
508	2	170
509	5	170
510	3	170
511	4	170
512	1	171
513	2	171
514	3	171
515	2	172
516	5	172
517	3	172
518	4	172
519	1	173
520	2	173
521	3	173
522	2	174
523	5	174
524	3	174
525	4	174
526	1	175
527	2	175
528	3	175
529	2	176
530	5	176
531	3	176
532	4	176
533	1	177
534	2	177
535	3	177
536	2	178
537	5	178
538	3	178
539	4	178
540	1	179
541	2	179
542	3	179
543	2	180
544	5	180
545	3	180
546	4	180
547	1	181
548	2	181
549	3	181
550	2	182
551	5	182
552	3	182
553	4	182
554	1	183
555	2	183
556	3	183
557	2	184
558	5	184
559	3	184
560	4	184
561	1	185
562	2	185
563	3	185
564	2	186
565	5	186
566	3	186
567	4	186
568	1	187
569	2	187
570	3	187
571	2	188
572	5	188
573	3	188
574	4	188
575	1	189
576	2	189
577	3	189
578	2	190
579	5	190
580	3	190
581	4	190
582	1	191
583	2	191
584	3	191
585	2	192
586	5	192
587	3	192
588	4	192
589	1	193
590	2	193
591	3	193
592	2	194
593	5	194
594	3	194
595	4	194
596	1	195
597	2	195
598	3	195
599	2	196
600	5	196
601	3	196
602	4	196
603	1	197
604	2	197
605	3	197
606	2	198
607	5	198
608	3	198
609	4	198
610	1	199
611	2	199
612	3	199
613	2	200
614	5	200
615	3	200
616	4	200
617	1	201
618	2	201
619	3	201
620	2	202
621	5	202
622	3	202
623	4	202
624	1	203
625	2	203
626	3	203
627	2	204
628	5	204
629	3	204
630	4	204
631	1	205
632	2	205
633	3	205
634	2	206
635	5	206
636	3	206
637	4	206
638	1	207
639	2	207
640	3	207
641	2	208
642	5	208
643	3	208
644	4	208
645	1	209
646	2	209
647	3	209
648	2	210
649	5	210
650	3	210
651	4	210
652	1	211
653	2	211
654	3	211
655	2	212
656	5	212
657	3	212
658	4	212
659	1	213
660	2	213
661	3	213
662	2	214
663	5	214
664	3	214
665	4	214
666	1	215
667	2	215
668	3	215
669	2	216
670	5	216
671	3	216
672	4	216
673	1	217
674	2	217
675	3	217
676	2	218
677	5	218
678	3	218
679	4	218
680	1	219
681	2	219
682	3	219
683	2	220
684	5	220
685	3	220
686	4	220
687	1	221
688	2	221
689	3	221
690	2	222
691	5	222
692	3	222
693	4	222
694	1	223
695	2	223
696	3	223
697	2	224
698	5	224
699	3	224
700	4	224
701	1	225
702	2	225
703	3	225
704	2	226
705	5	226
706	3	226
707	4	226
708	1	227
709	2	227
710	3	227
711	2	228
712	5	228
713	3	228
714	4	228
715	1	229
716	2	229
717	3	229
718	2	230
719	5	230
720	3	230
721	4	230
722	1	231
723	2	231
724	3	231
725	2	232
726	5	232
727	3	232
728	4	232
729	1	233
730	2	233
731	3	233
732	2	234
733	5	234
734	3	234
735	4	234
736	1	235
737	2	235
738	3	235
739	2	236
740	5	236
741	3	236
742	4	236
743	1	237
744	2	237
745	3	237
746	2	238
747	5	238
748	3	238
749	4	238
750	1	239
751	2	239
752	3	239
753	2	240
754	5	240
755	3	240
756	4	240
757	1	241
758	2	241
759	3	241
760	2	242
761	5	242
762	3	242
763	4	242
764	1	243
765	2	243
766	3	243
767	2	244
768	5	244
769	3	244
770	4	244
771	1	245
772	2	245
773	3	245
774	2	246
775	5	246
776	3	246
777	4	246
778	1	247
779	2	247
780	3	247
781	2	248
782	5	248
783	3	248
784	4	248
785	1	249
786	2	249
787	3	249
788	2	250
789	5	250
790	3	250
791	4	250
792	1	251
793	2	251
794	3	251
795	2	252
796	5	252
797	3	252
798	4	252
799	1	253
800	2	253
801	3	253
802	2	254
803	5	254
804	3	254
805	4	254
806	1	255
807	2	255
808	3	255
809	2	256
810	5	256
811	3	256
812	4	256
813	1	257
814	2	257
815	3	257
816	2	258
817	5	258
818	3	258
819	4	258
820	1	259
821	2	259
822	3	259
823	2	260
824	5	260
825	3	260
826	4	260
827	1	261
828	2	261
829	3	261
830	2	262
831	5	262
832	3	262
833	4	262
834	1	263
835	2	263
836	3	263
837	2	264
838	5	264
839	3	264
840	4	264
841	1	265
842	2	265
843	3	265
844	2	266
845	5	266
846	3	266
847	4	266
848	1	267
849	2	267
850	3	267
851	2	268
852	5	268
853	3	268
854	4	268
855	1	269
856	2	269
857	3	269
858	2	270
859	5	270
860	3	270
861	4	270
862	1	271
863	2	271
864	3	271
865	2	272
866	5	272
867	3	272
868	4	272
869	1	273
870	2	273
871	3	273
872	2	274
873	5	274
874	3	274
875	4	274
876	1	275
877	2	275
878	3	275
879	2	276
880	5	276
881	3	276
882	4	276
883	1	277
884	2	277
885	3	277
886	2	278
887	5	278
888	3	278
889	4	278
890	1	279
891	2	279
892	3	279
893	2	280
894	5	280
895	3	280
896	4	280
897	1	281
898	2	281
899	3	281
900	2	282
901	5	282
902	3	282
903	4	282
904	1	283
905	2	283
906	3	283
907	2	284
908	5	284
909	3	284
910	4	284
911	1	285
912	2	285
913	3	285
914	2	286
915	5	286
916	3	286
917	4	286
918	1	287
919	2	287
920	3	287
921	2	288
922	5	288
923	3	288
924	4	288
925	1	289
926	2	289
927	3	289
928	2	290
929	5	290
930	3	290
931	4	290
932	1	291
933	2	291
934	3	291
935	2	292
936	5	292
937	3	292
938	4	292
939	1	293
940	2	293
941	3	293
942	2	294
943	5	294
944	3	294
945	4	294
946	1	295
947	2	295
948	3	295
949	2	296
950	5	296
951	3	296
952	4	296
953	3	297
954	1	297
955	2	297
956	5	298
957	3	298
958	4	298
959	2	298
960	4	299
961	2	299
\.

COPY public.ab_role (id, name) FROM stdin;
1	Admin
2	Public
3	Viewer
4	User
5	Op
\.

COPY public.ab_permission_view_role (id, permission_view_id, role_id) FROM stdin;
1	2	3
2	4	3
3	5	3
4	6	3
5	7	3
6	8	3
7	9	3
8	10	3
9	11	3
10	12	3
11	13	3
12	14	3
13	15	3
14	16	3
15	17	3
16	18	3
17	19	3
18	20	3
19	21	3
20	22	3
21	23	3
22	24	3
23	25	3
24	26	3
25	27	3
26	28	3
27	29	3
28	30	3
29	31	3
30	32	3
31	33	3
32	34	3
33	35	3
34	36	3
35	2	4
36	4	4
37	5	4
38	6	4
39	7	4
40	8	4
41	9	4
42	10	4
43	11	4
44	12	4
45	13	4
46	14	4
47	15	4
48	16	4
49	17	4
50	18	4
51	19	4
52	20	4
53	21	4
54	22	4
55	23	4
56	24	4
57	25	4
58	26	4
59	27	4
60	28	4
61	29	4
62	30	4
63	31	4
64	32	4
65	33	4
66	34	4
67	35	4
68	36	4
69	1	4
70	3	4
71	37	4
72	38	4
73	39	4
74	40	4
75	41	4
76	42	4
77	43	4
78	44	4
79	2	5
80	4	5
81	5	5
82	6	5
83	7	5
84	8	5
85	9	5
86	10	5
87	11	5
88	12	5
89	13	5
90	14	5
91	15	5
92	16	5
93	17	5
94	18	5
95	19	5
96	20	5
97	21	5
98	22	5
99	23	5
100	24	5
101	25	5
102	26	5
103	27	5
104	28	5
105	29	5
106	30	5
107	31	5
108	32	5
109	33	5
110	34	5
111	35	5
112	36	5
113	1	5
114	3	5
115	37	5
116	38	5
117	39	5
118	40	5
119	41	5
120	42	5
121	43	5
122	44	5
123	45	5
124	46	5
125	47	5
126	48	5
127	49	5
128	50	5
129	51	5
130	52	5
131	53	5
132	54	5
133	55	5
134	56	5
135	57	5
136	58	5
137	59	5
138	60	5
139	61	5
140	62	5
141	63	5
142	64	5
143	65	5
144	66	5
145	67	5
146	68	5
147	69	5
148	70	5
149	71	5
150	72	5
151	73	5
152	74	5
153	75	5
154	2	1
155	4	1
156	5	1
157	6	1
158	7	1
159	8	1
160	9	1
161	10	1
162	11	1
163	12	1
164	13	1
165	14	1
166	15	1
167	16	1
168	17	1
169	18	1
170	19	1
171	20	1
172	21	1
173	22	1
174	23	1
175	24	1
176	25	1
177	26	1
178	27	1
179	28	1
180	29	1
181	30	1
182	31	1
183	32	1
184	33	1
185	34	1
186	35	1
187	36	1
188	1	1
189	3	1
190	37	1
191	38	1
192	39	1
193	40	1
194	41	1
195	42	1
196	43	1
197	44	1
198	45	1
199	46	1
200	47	1
201	48	1
202	49	1
203	50	1
204	51	1
205	52	1
206	53	1
207	54	1
208	55	1
209	56	1
210	57	1
211	58	1
212	59	1
213	60	1
214	61	1
215	62	1
216	63	1
217	64	1
218	65	1
219	66	1
220	67	1
221	68	1
222	69	1
223	70	1
224	71	1
225	72	1
226	73	1
227	74	1
228	75	1
229	76	1
230	77	1
231	78	1
232	79	1
233	80	1
234	81	1
235	82	1
236	83	1
237	84	1
238	85	1
239	86	1
240	87	1
241	88	1
242	89	1
243	90	1
244	91	1
245	92	1
246	93	1
247	94	1
248	95	1
249	96	1
250	97	1
251	98	1
252	99	1
253	100	1
254	101	1
255	102	1
256	103	1
257	104	1
258	105	1
259	960	5
260	961	5
261	960	1
262	961	1
\.

COPY public.slot_pool (id, pool, slots, description, include_deferred, team_name) FROM stdin;
1	default_pool	128	Default pool	f	\N
\.
