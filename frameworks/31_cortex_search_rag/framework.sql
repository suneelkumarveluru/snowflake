CREATE OR REPLACE TABLE RUNBOOK_DOCS(DOC_ID VARCHAR,TITLE VARCHAR,BODY VARCHAR,APPROVED BOOLEAN) CHANGE_TRACKING=TRUE;
INSERT INTO RUNBOOK_DOCS VALUES('R1','Missing batch','Confirm the source manifest exists. Compare expected and observed row counts before retrying.',TRUE),('R2','Quality failure','Inspect quarantine records and review the data quality rule results. Submit a corrected batch with a new ID.',TRUE),('R3','Restricted runbook','Restricted example not approved for indexing.',FALSE);
CREATE OR REPLACE TABLE QUESTION_QUEUE(QUESTION_ID VARCHAR,QUESTION VARCHAR);
INSERT INTO QUESTION_QUEUE VALUES('Q1','What should I do when a batch has missing records?');
CREATE OR REPLACE VIEW APPROVED_KNOWLEDGE AS SELECT DOC_ID,TITLE,BODY FROM RUNBOOK_DOCS WHERE APPROVED;
-- Deterministic lexical retrieval for offline verification; live.sql builds real Cortex Search.
CREATE OR REPLACE TABLE RETRIEVED_CONTEXT AS SELECT q.QUESTION_ID,d.DOC_ID,d.TITLE,d.BODY
 FROM QUESTION_QUEUE q CROSS JOIN APPROVED_KNOWLEDGE d WHERE d.BODY ILIKE '%batch%';
CREATE OR REPLACE VIEW RAG_CONTEXT AS SELECT QUESTION_ID,LISTAGG('['||DOC_ID||'] '||BODY,'\n') WITHIN GROUP(ORDER BY DOC_ID) CONTEXT,
 LISTAGG(DOC_ID,',') WITHIN GROUP(ORDER BY DOC_ID) SOURCES FROM RETRIEVED_CONTEXT GROUP BY QUESTION_ID;
CREATE OR REPLACE TABLE ANSWER_DRAFTS AS SELECT QUESTION_ID,'Check manifest and reconcile counts [R1]. Review the quality output and correct the batch [R2].' ANSWER,SOURCES,'PENDING_REVIEW' STATUS FROM RAG_CONTEXT;
