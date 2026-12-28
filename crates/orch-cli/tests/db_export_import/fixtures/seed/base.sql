-- Invented data for db_export_import. No real project, person, host or key.
-- Apply to a database that the shipped migrations have just made, at schema 7,
-- 10 or 13, before any project is created. Expected rows: expected/source.json.
--
-- Scope: tables that hold plain columns. Tasks, runs, agents, teams, goals,
-- templates, config, context, messages, leases and retries are not written here:
-- their detail documents have to come from the product's own writers.
-- The task and run ids below therefore name no task or run row.

-- Make the values that the migrations take from the clock or from random fixed.
UPDATE schema_migrations SET applied_at=1000;
UPDATE daemon_config SET value='0123456789abcdef0123456789abcdef' WHERE key='lineage';
UPDATE identities SET created_at=1000 WHERE id IN ('local_owner','local_worker');

INSERT INTO projects(project_id,id,name,status,created_at,revision)
  VALUES('prj_s8fixture','prj_s8fixture','s8 invented project','active',0,1);

INSERT INTO project_sources(project_id,adapter,location,default_branch,landing,revision)
  VALUES('prj_s8fixture','local','/synthetic/source project','main','merge',1);

-- Registrations and files are one set (R114). The last is awaiting sweep.
INSERT INTO blobs(project_id,sha256,size,storage_location,created_at,unreferenced_since) VALUES
  ('prj_s8fixture','fcee101ad59f25d73a324ef7ec41bb79f6f44cbc0ad1f938bead25f00aca0b97',28,'disk',100,NULL),
  ('prj_s8fixture','5dce4d8d59c38a0ee3cbb2ccc297cece67221f95360b7d8e4ed50ae5f6a6aedf',8,'disk',101,NULL),
  ('prj_s8fixture','e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855',0,'disk',102,NULL),
  ('prj_s8fixture','0e8d1512ac6863e655c7fad609d8324a931d0ddda1c5f9aff24e251e1c18b5e5',36,'disk',103,NULL),
  ('prj_s8fixture','1f01bbc6d3550e6f1edd5a241299a5cea7eabaa790986900348852e4c791f532',34,'disk',104,300);

INSERT INTO task_attachments(project_id,task_id,name,sha256) VALUES
  ('prj_s8fixture','tsk_s8fix1','note.txt','fcee101ad59f25d73a324ef7ec41bb79f6f44cbc0ad1f938bead25f00aca0b97'),
  ('prj_s8fixture','tsk_s8fix1','raw.bin','5dce4d8d59c38a0ee3cbb2ccc297cece67221f95360b7d8e4ed50ae5f6a6aedf'),
  ('prj_s8fixture','tsk_s8fix1','empty','e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855');

INSERT INTO run_events(project_id,run_id,seq,at,type,payload) VALUES
  ('prj_s8fixture','run_s8fix1',1,11,'agent.output','{"text":"one"}'),
  ('prj_s8fixture','run_s8fix1',2,12,'agent.output','["orch.event.blob.v1","0e8d1512ac6863e655c7fad609d8324a931d0ddda1c5f9aff24e251e1c18b5e5"]');

INSERT INTO run_event_gaps(project_id,run_id,after_seq,dropped)
  VALUES('prj_s8fixture','run_s8fix1',2,3);

-- NULL beside '', text '1' beside integer 1, non-ASCII text and an inner NUL.
INSERT INTO results(project_id,run_id,goal_id,task_id,claimed_verdict,verdict,summary,base_sha,head_sha,tests_passed,tests_failed,created_at) VALUES
  ('prj_s8fixture','run_s8fix1',NULL,'tsk_s8fix1',NULL,'','1',NULL,NULL,1,0,10),
  ('prj_s8fixture','run_s8fix2','goal_s8fix1','tsk_s8fix1','passed',NULL,'naïve ✓ "quoted"
second line','',NULL,NULL,NULL,11),
  ('prj_s8fixture','run_s8fix3',NULL,'tsk_s8fix1',NULL,NULL,CAST(x'610062' AS TEXT),NULL,NULL,0,1,12);

-- Two pending stops, one done stop and two commands of another kind.
INSERT INTO intents(project_id,id,worker_id,run_id,kind,payload,created_at,done_at) VALUES
  ('prj_s8fixture',1,NULL,'run_s8fix1','process.stop','{}',1,NULL),
  ('prj_s8fixture',2,'local_worker','run_s8fix2','process.stop','{}',2,NULL),
  ('prj_s8fixture',3,NULL,'run_s8fix3','process.stop','{}',3,4),
  ('prj_s8fixture',4,NULL,NULL,'workspace.remove','{}',5,NULL),
  ('',1,NULL,NULL,'workspace.remove','{}',6,NULL);

INSERT INTO request_keys(identity_id,project_id,run_id,epoch,key,op,req_sha256,state,result,result_truncated,commit_seq,created_at,expires_at) VALUES
  ('local_owner','prj_s8fixture','',0,'1','s8.op','s8-request-hash-1','done','',0,1,1,9223372036854775807),
  ('local_worker','prj_s8fixture','run_s8fix1',1,'s8-key','s8.op','s8-request-hash-2','in_flight',NULL,0,NULL,1,2);

-- Identity and token controls. Token hashes are labels, not digests of a secret.
INSERT INTO identities(id,kind,name,enabled,confirmed_at,created_at,disabled_at,revision) VALUES
  ('svc','service','S8 service',1,NULL,0,NULL,1),
  ('off','service','S8 disabled service',0,NULL,0,1,2),
  ('wrk','worker','S8 invented worker',1,500,400,NULL,3);

INSERT INTO identity_tokens(id,identity_id,token_sha256,allows_destructive,label,created_at,expires_at,revoked_at,last_used_at) VALUES
  ('tkn_kept','svc','s8-hash-kept',1,'ci',0,42,NULL,41),
  ('tkn_later','local_worker','s8-hash-later',0,NULL,0,NULL,NULL,NULL),
  ('tkn_empty','wrk','s8-hash-empty',0,'',0,NULL,NULL,NULL),
  ('tkn_revoked','svc','s8-hash-revoked',0,NULL,0,NULL,7,NULL),
  ('tkn_of_off','off','s8-hash-off',0,NULL,0,NULL,NULL,NULL);

-- A resolved item. The insert trigger of migration 2 also writes its counter.
INSERT INTO attention(id,project_id,kind,subject_kind,subject_id,severity,title,detail,author_kind,author_run_id,opened_at,acked_at,acked_by,resolved_at,resolved_by,resolved_reason,revision,facts_json)
  VALUES('7','prj_s8fixture','dispatch_off','project','prj_s8fixture','warning','S8 invented item',NULL,'daemon',NULL,100,NULL,NULL,200,'local_owner','s8 resolved',2,'{}');

INSERT INTO counters(project_id,name,value) VALUES
  ('prj_s8fixture','s8:max',9223372036854775807),
  ('prj_s8fixture','s8:zero',0);

INSERT INTO import_manifest(project_id,entity,entity_id,source_sha256,imported_at)
  VALUES('prj_s8fixture','task','tsk_s8fix1','fcee101ad59f25d73a324ef7ec41bb79f6f44cbc0ad1f938bead25f00aca0b97',20);
