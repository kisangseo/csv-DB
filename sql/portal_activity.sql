-- Run once in bcsodb before deploying the portal.
IF OBJECT_ID(N'search.portal_activity', N'U') IS NULL
BEGIN
    CREATE TABLE search.portal_activity (
        event_id bigint IDENTITY(1,1) PRIMARY KEY,
        occurred_at datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME(),
        actor_id nvarchar(128) NOT NULL,
        actor_email nvarchar(320) NOT NULL,
        action_name nvarchar(32) NOT NULL,
        detail nvarchar(512) NOT NULL,
        login_digest char(64) NULL
    );
    CREATE UNIQUE INDEX IX_portal_activity_login
        ON search.portal_activity(login_digest) WHERE login_digest IS NOT NULL;
END;
