SELECT 'two protected records' TEST,COUNT(*)=2 PASSED FROM CUSTOMER_SAFE
UNION ALL SELECT 'policy matches role',COUNT_IF(EMAIL=IFF(IS_ROLE_IN_SESSION('ACCOUNTADMIN'),IFF(ID='C1','alice@example.test','bob@example.test'),'***@***'))=2 FROM CUSTOMER_SAFE;
