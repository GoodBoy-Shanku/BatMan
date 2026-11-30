-- Control state belongs to this one dedicated retail feed. Never reset it on deployment.
IF OBJECT_ID('etl.feed_state','U') IS NULL
BEGIN
 CREATE TABLE etl.feed_state(id int PRIMARY KEY CHECK(id=1), last_lsn varchar(22) NOT NULL DEFAULT '',
  pending_mode char(1) NULL, pending_from varchar(22) NULL, pending_to varchar(22) NULL,
  pending_snapshot nvarchar(36) NULL, modified_utc datetime2 NOT NULL DEFAULT SYSUTCDATETIME());
 INSERT etl.feed_state(id) VALUES(1);
END;
IF OBJECT_ID('etl.batch_history','U') IS NULL
 CREATE TABLE etl.batch_history(batch_id uniqueidentifier PRIMARY KEY, mode char(1) NOT NULL,
  from_lsn varchar(22) NOT NULL, to_lsn varchar(22) NOT NULL, committed_utc datetime2 NOT NULL DEFAULT SYSUTCDATETIME());
GO
CREATE OR ALTER PROCEDURE etl.usp_begin_batch @bootstrap_id nvarchar(36)
WITH EXECUTE AS OWNER
AS
BEGIN
 SET NOCOUNT ON; SET XACT_ABORT ON;
 DECLARE @last varchar(22), @mode char(1), @lo varchar(22), @hi varchar(22), @snapshot nvarchar(36);
 DECLARE @plan TABLE(mode char(1),from_lsn varchar(22),to_lsn varchar(22));
 BEGIN TRAN;
 SELECT @last=last_lsn,@mode=pending_mode,@lo=pending_from,@hi=pending_to,@snapshot=pending_snapshot FROM etl.feed_state WITH(UPDLOCK,HOLDLOCK) WHERE id=1;
 IF @mode IS NULL
 BEGIN
  INSERT @plan EXEC etl.usp_plan_window @last,@bootstrap_id;
  SELECT @mode=mode,@lo=from_lsn,@hi=to_lsn FROM @plan;
  SET @snapshot=@bootstrap_id;
  IF @mode<>'N' UPDATE etl.feed_state SET pending_mode=@mode,pending_from=@lo,pending_to=@hi,pending_snapshot=@snapshot,modified_utc=SYSUTCDATETIME() WHERE id=1;
 END
 ELSE IF @bootstrap_id<>ISNULL(@snapshot,'') THROW 51101,'Retry the same pending window and bootstrap ID',1;
 COMMIT;
 SELECT @last last_lsn,@mode mode,@lo from_lsn,@hi to_lsn,ISNULL(@snapshot,'') bootstrap_id;
END;
GO
CREATE OR ALTER PROCEDURE etl.usp_commit_batch @batch_id nvarchar(36),@mode char(1),@from_lsn varchar(22),@to_lsn varchar(22),@expected_lsn varchar(22)
WITH EXECUTE AS OWNER
AS
BEGIN
 SET NOCOUNT ON; SET XACT_ABORT ON;
 DECLARE @id uniqueidentifier=TRY_CONVERT(uniqueidentifier,@batch_id);
 IF @id IS NULL THROW 51102,'Invalid batch ID',1;
 BEGIN TRAN;
 IF EXISTS(SELECT 1 FROM etl.batch_history WITH(UPDLOCK,HOLDLOCK) WHERE batch_id=@id AND to_lsn=@to_lsn AND from_lsn=@from_lsn AND mode=@mode) BEGIN COMMIT; RETURN; END;
 IF @mode='N' THROW 51103,'No-op must not commit',1;
 UPDATE etl.feed_state SET last_lsn=@to_lsn,pending_mode=NULL,pending_from=NULL,pending_to=NULL,pending_snapshot=NULL,modified_utc=SYSUTCDATETIME()
 WHERE id=1 AND last_lsn=@expected_lsn AND pending_mode=@mode AND pending_from=@from_lsn AND pending_to=@to_lsn;
 IF @@ROWCOUNT<>1 THROW 51104,'Checkpoint compare-and-set failed',1;
 INSERT etl.batch_history(batch_id,mode,from_lsn,to_lsn) VALUES(@id,@mode,@from_lsn,@to_lsn);
 COMMIT;
END;
GO
CREATE OR ALTER PROCEDURE etl.usp_health WITH EXECUTE AS OWNER AS
BEGIN
 SET NOCOUNT ON;
 IF (SELECT COUNT(*) FROM cdc.change_tables WHERE capture_instance IN ('dbo_departments','dbo_categories','dbo_customers','dbo_products','dbo_order_items') AND supports_net_changes=1)<>5 THROW 51105,'CDC configuration invalid',1;
 SELECT last_lsn,pending_mode FROM etl.feed_state WHERE id=1;
END;
GO
