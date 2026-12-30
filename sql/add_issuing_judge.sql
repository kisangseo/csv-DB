-- Run in the portal database before deploying the application.
IF COL_LENGTH('search.records', 'issuing_judge') IS NULL
    ALTER TABLE search.records ADD issuing_judge nvarchar(255) NULL;
GO

-- Copy only one standalone portal label per record. Keep notes and IDs intact.
UPDATE r
SET issuing_judge = j.judge_name
FROM search.records AS r
CROSS APPLY (
    SELECT COUNT(*) AS labels,
           MAX(TRIM(SUBSTRING(value, LEN(N'Issuing Judge:') + 1, 4000))) AS judge_name,
           MAX(DATALENGTH(value)) AS line_bytes
    FROM STRING_SPLIT(REPLACE(CONVERT(nvarchar(max), r.notes), CHAR(13), N''), CHAR(10))
    WHERE value LIKE N'Issuing Judge: %'
) AS j
WHERE r.department = 'BCSO_ACTIVE_WARRANTS'
  AND r.issuing_judge IS NULL
  AND r.notes LIKE N'%Issuing Judge: %'
  AND j.labels = 1
  AND j.line_bytes <= 8000
  AND DATALENGTH(j.judge_name) BETWEEN 2 AND 510;

SELECT @@ROWCOUNT AS judges_copied;
