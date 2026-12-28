-- Schema 13 only. The row keeps the lineage that wrote it through a restore.
INSERT INTO maintenance_jobs(project_id,job,lineage,due_at,submission,step,pass_due,task_id,run_id,agent_id,epoch,effect,finding,at)
  VALUES('prj_s8fixture','leases.expire','0123456789abcdef0123456789abcdef',5000,1,'complete',4000,NULL,NULL,NULL,NULL,NULL,NULL,4500);
